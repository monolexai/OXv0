pub mod agent;
pub mod ai;
pub mod session;
pub mod tools;
pub mod resources;
pub mod preferences;
pub mod safety;
pub mod tui_bridge;
pub mod control;
mod model_identity;

pub type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;
