use ox_queue::{Draft, Kind, QueueMode};
use serde_json::{json, Value};
use std::collections::VecDeque;

pub(super) fn prompt_content(text: &str, images: &[Value]) -> Vec<Value> {
    let mut content = Vec::with_capacity(images.len() + usize::from(!text.is_empty()));
    if !text.is_empty() {
        content.push(json!({"type":"text","text":text}));
    }
    content.extend_from_slice(images);
    content
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Delivery {
    pub delivery_id: String,
    pub session_id: String,
    pub attempt_id: String,
}

#[derive(Clone)]
struct Item {
    admission_id: Option<String>,
    delivery: Option<Delivery>,
    origin: Option<ox_protocol::prompt::PromptOrigin>,
    text: String,
    images: Vec<Value>,
}

#[derive(Clone,Default)]
pub struct Queue {
    steering: VecDeque<Item>,
    follow_up: VecDeque<Item>,
    revision: u64,
    pub steering_mode: QueueMode,
    pub follow_up_mode: QueueMode,
}

impl Queue {
    pub fn pending(&self, kind: Kind) -> usize {
        match kind {
            Kind::Steering => self.steering.len(),
            Kind::FollowUp => self.follow_up.len(),
        }
    }

    pub fn set_mode(&mut self, follow_up: bool, all: bool) {
        let mode = if all { QueueMode::All } else { QueueMode::OneAtATime };
        if follow_up {
            self.follow_up_mode = mode;
        } else {
            self.steering_mode = mode;
        }
    }

    pub fn push(&mut self, text: String, follow_up: bool) -> Result<Value, String> {
        if text.trim().is_empty() {
            return Err("empty queued message".into());
        }
        self.push_images(text, Vec::new(), follow_up)
    }

    pub fn push_images(
        &mut self,
        text: String,
        images: Vec<Value>,
        follow_up: bool,
    ) -> Result<Value, String> {
        crate::ai::image::validate_prompt(&text, &images)?;
        self.revision += 1;
        let item = Item {
            admission_id: None,
            delivery: None,
            origin: None,
            text,
            images,
        };
        if follow_up {
            self.follow_up.push_back(item);
        } else {
            self.steering.push_back(item);
        }
        Ok(self.snapshot())
    }

    pub fn snapshot(&self) -> Value {
        let steering: Vec<_> = self.steering.iter().map(|item| item.text.as_str()).collect();
        let follow_up: Vec<_> = self.follow_up.iter().map(|item| item.text.as_str()).collect();
        ox_queue::snapshot(&steering, &follow_up, self.revision)
    }

    pub fn push_prompt(&mut self, prompt: ox_protocol::prompt::PromptSubmission, follow_up: bool) -> Result<Value,String> {
        let result=self.push(prompt.text,follow_up)?;
        let queue=if follow_up {&mut self.follow_up}else{&mut self.steering};
        queue.back_mut().expect("just inserted").origin=Some(prompt.origin);
        Ok(result)
    }

    pub(crate) fn push_admission(&mut self, id: String, text: String, images: Vec<Value>, follow_up: bool,
        origin: Option<ox_protocol::prompt::PromptOrigin>) -> Result<Value, String> {
        let result = self.push_images(text, images, follow_up)?;
        let queue = if follow_up { &mut self.follow_up } else { &mut self.steering };
        let item = queue.back_mut().expect("just inserted admission");
        item.admission_id = Some(id);
        item.origin = origin;
        Ok(result)
    }

    pub(crate) fn next_admission(&self, allow_follow_up: bool) -> Option<&str> {
        self.next_item(allow_follow_up).and_then(|item| item.admission_id.as_deref())
    }

    pub(crate) fn admission_ids(&self) -> Vec<&str> {
        self.steering.iter().chain(&self.follow_up).filter_map(|item| item.admission_id.as_deref()).collect()
    }

    pub(crate) fn remove_admission(&mut self, id: &str) {
        let before = self.steering.len() + self.follow_up.len();
        self.steering.retain(|item| item.admission_id.as_deref() != Some(id));
        self.follow_up.retain(|item| item.admission_id.as_deref() != Some(id));
        if self.steering.len() + self.follow_up.len() != before {
            self.revision = self.revision.saturating_add(1);
        }
    }

    pub fn next_origin(&self, allow_follow_up:bool)->Option<&ox_protocol::prompt::PromptOrigin> {
        self.next_item(allow_follow_up).and_then(|item|item.origin.as_ref())
    }
    pub fn push_delivery(&mut self, text: String, delivery: Delivery) -> Result<Value, String> {
        let result = self.push(text, false)?;
        self.steering.back_mut().expect("inserted delivery").delivery = Some(delivery);
        Ok(result)
    }
    pub fn next_delivery(&self, allow_follow_up: bool) -> Option<&Delivery> {
        self.next_item(allow_follow_up).and_then(|item| item.delivery.as_ref())
    }

    pub fn clear(&mut self) -> Value {
        self.revision += 1;
        let drafts = |items: VecDeque<Item>| {
            items.into_iter().map(|item| Draft { text: item.text, images: item.images }).collect::<Vec<_>>()
        };
        let steering = drafts(std::mem::take(&mut self.steering));
        let follow_up = drafts(std::mem::take(&mut self.follow_up));
        ox_queue::cleared(&steering, &follow_up, self.revision)
    }

    pub fn next(&self, allow_follow_up: bool) -> Option<&str> {
        self.next_item(allow_follow_up)
            .map(|item| item.text.as_str())
    }

    pub fn next_images(&self, allow_follow_up: bool) -> &[Value] {
        self.next_item(allow_follow_up)
            .map(|item| item.images.as_slice())
            .unwrap_or(&[])
    }

    fn next_item(&self, allow_follow_up: bool) -> Option<&Item> {
        self.steering
            .front()
            .or_else(|| allow_follow_up.then(|| self.follow_up.front()).flatten())
    }

    pub fn batch_len(&self, allow_follow_up: bool) -> usize {
        if !self.steering.is_empty() {
            self.steering_mode.take(self.steering.len())
        } else if allow_follow_up {
            self.follow_up_mode.take(self.follow_up.len())
        } else {
            0
        }
    }

    pub fn consume(&mut self) {
        let item = self
            .steering
            .pop_front()
            .or_else(|| self.follow_up.pop_front());
        if item.is_some() {
            self.revision += 1;
        }
    }
}

