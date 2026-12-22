use crate::resources::Config;
use ox_ai::model_store::preferences as store;
use serde_json::{Map, Value};
pub use store::visible;

pub fn load(config: &Config) -> Value {
    store::load(&config.agent_dir, &config.display_settings_path())
}

pub fn load_in(config: &Config, display_path: &std::path::Path) -> Value {
    store::load(&config.agent_dir, display_path)
}

pub fn save(config: &Config, updates: Map<String, Value>) -> Result<Value, String> {
    store::save(&config.agent_dir, &config.display_settings_path(), updates)
}
