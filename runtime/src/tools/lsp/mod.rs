mod framing;
mod connection;
mod config;
mod manager;
pub mod discovery;
pub use config::ServerConfig;
pub use config::load as configured;
pub use manager::{Manager, Status, Submitted};
