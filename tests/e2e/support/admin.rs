use std::time::Duration;

use serde_json::Value;

use super::wait_until;

pub struct Admin {
    http: reqwest::Client,
    base: String,
}

impl Admin {
    pub fn new(port: u16) -> Self {
        Self {
            http: reqwest::Client::new(),
            base: format!("http://127.0.0.1:{port}"),
        }
    }

    pub async fn healthz(&self) -> bool {
        match self.http.get(format!("{}/healthz", self.base)).send().await {
            Ok(response) => response.status().is_success(),
            Err(_) => false,
        }
    }

    pub async fn status(&self) -> Value {
        self.http
            .get(format!("{}/status", self.base))
            .send()
            .await
            .expect("`GET /status` failed")
            .json()
            .await
            .expect("status response is JSON")
    }

    pub async fn evict(&self, target_bytes: u64) -> Value {
        self.http
            .post(format!("{}/evict?target_bytes={target_bytes}", self.base))
            .send()
            .await
            .expect("`POST /evict` failed")
            .json()
            .await
            .expect("evict response is JSON")
    }

    pub async fn wait_reconciled(&self) -> Value {
        wait_until("reconcile to finish", Duration::from_secs(60), || async {
            let status = self.status().await;
            (status["reconcile"]["state"] == "done").then_some(status)
        })
        .await
    }

    pub async fn wait_status<F: Fn(&Value) -> bool>(
        &self,
        what: &str,
        timeout: Duration,
        condition: F,
    ) -> Value {
        wait_until(what, timeout, || async {
            let status = self.status().await;
            condition(&status).then_some(status)
        })
        .await
    }
}
