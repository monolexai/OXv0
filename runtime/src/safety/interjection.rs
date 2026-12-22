pub fn format_steer_prompt(user_text: &str) -> String {
    ox_queue::steering_text(user_text, ox_queue::Boundary::AfterTools)
}

pub fn extract_user_query(text: &str) -> Option<&str> {
    ox_queue::interjection_query(text)
}

