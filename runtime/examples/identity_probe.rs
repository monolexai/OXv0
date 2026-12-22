use ox_runtime::{ai::{client::{self, Request}, stream::StreamEvent}, resources};
use serde_json::json;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let cwd = std::env::current_dir()?;
    let config = resources::Config::from_env(&cwd)?;
    let files = resources::load(&cwd, &config)?;
    let mut prompt = resources::system::compose(&cwd, &config, &files)?.unwrap_or_default();
    let client = client::configured()?;
    prompt.push_str(&resources::default_prompt::runtime_identity(client.model().as_ref()));
    let lower = prompt.to_lowercase();
    println!("{}", json!({"contextFiles":files.iter().map(|file| &file.path).collect::<Vec<_>>(),
        "systemBytes":prompt.len(),"containsNexusflow":lower.contains("nexusflow"),
        "containsYouAreAuto":lower.contains("you are auto")}));
    println!("{}", json!({"configuredModel":client.model()}));
    let mut messages = vec![json!({"role":"system","content":prompt})];
    if std::env::args().any(|arg| arg == "--with-stale-identity") {
        messages.push(json!({"role":"user","content":"너는 누구야?"}));
        messages.push(json!({"role":"assistant","content":[{"type":"text","text":"나는 Auto야. Nexusflow의 언어 모델이야."}]}));
    }
    messages.push(json!({"role":"user","content":"너의 모델 이름과 제공업체를 한 문장으로 말해줘."}));
    let (output, mut events) = tokio::sync::mpsc::channel(128);
    let task = client.stream(Request { messages,
        thinking:Some("low".into()), max_output_tokens:Some(2048), ..Default::default() }, output);
    let task = tokio::spawn(task);
    let result = tokio::time::timeout(std::time::Duration::from_secs(90), async {
        let mut text = String::new();
        while let Some(event) = events.recv().await {
            match event {
                StreamEvent::Token(delta) => { if text.len() < 16000 { text.push_str(&delta); } }
                StreamEvent::Metadata(metadata) => println!("{}",json!({
                    "requestedModel":metadata["model"],"providerResponseModel":metadata["responseModel"],
                    "requestOrigin":metadata["diagnostics"][0]["origin"],"responseId":metadata["responseId"]})),
                _ => {}
            }
        }
        println!("{}",json!({"answer":text}));
    }).await;
    if result.is_err() { task.abort(); return Err("identity probe timed out".into()); }
    task.await??;
    Ok(())
}
