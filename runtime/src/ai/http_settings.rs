use std::{future::Future, time::Duration};

#[derive(Clone, Copy, Debug)]
pub struct HttpSettings {
    pub idle_timeout_ms: Option<u64>,
}

impl Default for HttpSettings {
    fn default() -> Self {
        Self {
            idle_timeout_ms: Some(60_000),
        }
    }
}

impl HttpSettings {
    pub async fn wait<T>(
        &self,
        future: impl Future<Output = Result<T, reqwest::Error>>,
        context: &str,
    ) -> Result<T, String> {
        let result = match self.idle_timeout_ms {
            Some(ms) => tokio::time::timeout(Duration::from_millis(ms), future)
                .await
                .map_err(|_| format!("{context} (idle timeout)"))?,
            None => future.await,
        };
        result.map_err(|error| super::errors::transport(error, context))
    }
}
