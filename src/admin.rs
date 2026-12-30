//! Client for the admin's executor API: `POST {admin}/api/{registry,registryRemove,callback}`.

use std::time::Duration;

use serde::Serialize;

use crate::model::{ApiResponse, CallbackData, CallbackRequest, RegistryRequest};

pub(crate) const HEADER_ACCESS_TOKEN: &str = "XXL-JOB-ACCESS-TOKEN";
pub(crate) const HEADER_APP_NAME: &str = "XXL-JOB-APPNAME";

#[derive(Debug, Clone)]
pub(crate) struct AdminClient {
    http: reqwest::Client,
    bases: Vec<String>,
    token: String,
    app_name: String,
}

impl AdminClient {
    pub(crate) fn new(
        bases: Vec<String>,
        token: String,
        app_name: String,
        timeout: Duration,
    ) -> Result<Self, reqwest::Error> {
        let http = reqwest::Client::builder()
            .connect_timeout(timeout)
            .timeout(timeout)
            .build()?;
        Ok(Self {
            http,
            bases,
            token,
            app_name,
        })
    }

    async fn post<B: Serialize>(
        &self,
        base: &str,
        uri: &str,
        body: &B,
    ) -> Result<ApiResponse<serde_json::Value>, String> {
        let resp = self
            .http
            .post(format!("{base}/api/{uri}"))
            .header(HEADER_ACCESS_TOKEN, &self.token)
            .header(HEADER_APP_NAME, &self.app_name)
            .json(body)
            .send()
            .await
            .map_err(|e| e.to_string())?;
        let status = resp.status();
        let text = resp.text().await.map_err(|e| e.to_string())?;
        serde_json::from_str(&text).map_err(|_| {
            format!(
                "http {status}, not an xxl-job response: {}",
                truncate(&text, 200)
            )
        })
    }

    /// Tries each admin in turn until one succeeds (what the Java executor does). Returns the last failure otherwise.
    async fn post_any<B: Serialize>(&self, uri: &str, body: &B) -> Result<(), String> {
        let mut last = String::from("no admin address");
        for base in &self.bases {
            match self.post(base, uri, body).await {
                Ok(r) if r.is_success() => return Ok(()),
                Ok(r) => {
                    last = format!("{base}: code={}, msg={}", r.code, r.msg.unwrap_or_default())
                }
                Err(e) => last = format!("{base}: {e}"),
            }
        }
        Err(last)
    }

    pub(crate) async fn registry(&self, req: &RegistryRequest) -> Result<(), String> {
        self.post_any("registry", req).await
    }

    pub(crate) async fn registry_remove(&self, req: &RegistryRequest) -> Result<(), String> {
        self.post_any("registryRemove", req).await
    }

    pub(crate) async fn callback(&self, list: &[CallbackData]) -> Result<(), String> {
        self.post_any(
            "callback",
            &CallbackRequest {
                callback_list: list.to_vec(),
            },
        )
        .await
    }
}

pub(crate) fn truncate(s: &str, max_chars: usize) -> String {
    match s.char_indices().nth(max_chars) {
        Some((i, _)) => format!("{}...", &s[..i]),
        None => s.to_string(),
    }
}
