//! The embedded HTTP server the admin calls: `POST /beat`, `/idleBeat`, `/trigger`, `/kill`, `/log`.
//! Every answer is HTTP 200 with an xxl-job JSON response, as with the Java executor's Netty server.

use std::sync::Arc;

use axum::Router;
use axum::body::Bytes;
use axum::extract::State;
use axum::http::{HeaderMap, HeaderValue, Method, Uri, header};
use axum::response::{IntoResponse, Response};
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::admin::{HEADER_ACCESS_TOKEN, HEADER_APP_NAME};
use crate::joblog::LogStore;
use crate::model::{ApiResponse, JobIdRequest, LogRequest, TriggerRequest};
use crate::worker::Workers;

pub(crate) struct AppState {
    pub(crate) token: String,
    pub(crate) app_name: String,
    pub(crate) workers: Arc<Workers>,
    pub(crate) logs: LogStore,
}

pub(crate) fn router(state: Arc<AppState>) -> Router {
    Router::new().fallback(dispatch).with_state(state)
}

async fn dispatch(
    State(s): State<Arc<AppState>>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if method != Method::POST {
        return json(&ApiResponse::<String>::fail(
            "invalid request, HttpMethod not support.",
        ));
    }
    let token = headers
        .get(HEADER_ACCESS_TOKEN)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    let app = headers
        .get(HEADER_APP_NAME)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if token.trim().is_empty() || app.trim().is_empty() {
        return json(&ApiResponse::<String>::fail(
            "invalid request, accessToken or appname is empty.",
        ));
    }
    if !(constant_time_eq(token.as_bytes(), s.token.as_bytes()) && app == s.app_name) {
        return json(&ApiResponse::<String>::fail(
            "invalid request, accessToken or appname invalid.",
        ));
    }
    match uri.path() {
        "/beat" => json(&ApiResponse::<String>::success()),
        "/idleBeat" => with_body(&body, |r: JobIdRequest| s.workers.idle_beat(r.job_id)),
        "/trigger" => with_body(&body, |r: TriggerRequest| s.workers.trigger(r)),
        "/kill" => with_body(&body, |r: JobIdRequest| s.workers.kill(r.job_id)),
        "/log" => with_body(&body, |r: LogRequest| {
            ApiResponse::success_data(
                s.logs
                    .read(&s.logs.file_for(r.log_date_time, r.log_id), r.from_line_num),
            )
        }),
        other => json(&ApiResponse::<String>::fail(format!(
            "invalid request, uri-mapping({other}) not found."
        ))),
    }
}

fn with_body<Req: DeserializeOwned, Resp: Serialize>(
    body: &Bytes,
    f: impl FnOnce(Req) -> ApiResponse<Resp>,
) -> Response {
    match serde_json::from_slice::<Req>(body) {
        Ok(req) => json(&f(req)),
        Err(e) => json(&ApiResponse::<String>::fail(format!("request error:{e}"))),
    }
}

fn json<T: Serialize>(r: &ApiResponse<T>) -> Response {
    let body = serde_json::to_string(r)
        .unwrap_or_else(|_| r#"{"code":500,"msg":"serialize error"}"#.to_string());
    (
        [(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json;charset=UTF-8"),
        )],
        body,
    )
        .into_response()
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}
