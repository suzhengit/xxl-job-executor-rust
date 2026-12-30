//! Runs the executor against a fake admin and drives it over HTTP the way xxl-job-admin does.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::extract::{Path, State};
use axum::http::HeaderMap;
use axum::routing::post;
use axum::{Json, Router};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use xxl_job_executor::model::{CallbackData, CallbackRequest, RegistryRequest};
use xxl_job_executor::{Executor, ExecutorConfig, JobContext, JobResult};

const TOKEN: &str = "test_token";
const APP: &str = "test-executor";

#[derive(Default)]
struct Admin {
    registry: Vec<RegistryRequest>,
    removed: Vec<RegistryRequest>,
    callbacks: Vec<CallbackData>,
    bad_headers: usize,
}

type Shared = Arc<Mutex<Admin>>;

async fn admin_api(
    State(s): State<Shared>,
    Path(uri): Path<String>,
    headers: HeaderMap,
    body: String,
) -> Json<Value> {
    let ok = headers
        .get("XXL-JOB-ACCESS-TOKEN")
        .map(|v| v == TOKEN)
        .unwrap_or(false)
        && headers
            .get("XXL-JOB-APPNAME")
            .map(|v| v == APP)
            .unwrap_or(false);
    let mut a = s.lock().unwrap();
    if !ok {
        a.bad_headers += 1;
        return Json(
            json!({"code": 500, "msg": "invalid request, accessToken or appname invalid."}),
        );
    }
    match uri.as_str() {
        "registry" => a.registry.push(serde_json::from_str(&body).unwrap()),
        "registryRemove" => a.removed.push(serde_json::from_str(&body).unwrap()),
        "callback" => a.callbacks.extend(
            serde_json::from_str::<CallbackRequest>(&body)
                .unwrap()
                .callback_list,
        ),
        _ => return Json(json!({"code": 500, "msg": "not found"})),
    }
    Json(json!({"code": 200}))
}

async fn ok_job(ctx: JobContext) -> JobResult {
    ctx.log(format!("hello {}", ctx.param()));
    ctx.set_result_msg("done");
    Ok(())
}

async fn fail_job(_ctx: JobContext) -> JobResult {
    let n: i32 = "x".parse()?;
    let _ = n;
    Ok(())
}

async fn slow_job(ctx: JobContext) -> JobResult {
    ctx.log("sleeping");
    tokio::time::sleep(Duration::from_secs(30)).await;
    Ok(())
}

async fn panic_job(_ctx: JobContext) -> JobResult {
    panic!("boom");
}

struct Env {
    admin: Shared,
    http: reqwest::Client,
    executor: String,
    stop: tokio::sync::oneshot::Sender<()>,
    run: tokio::task::JoinHandle<Result<(), xxl_job_executor::Error>>,
}

async fn start() -> Env {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("xxl_job_executor=debug")
        .with_test_writer()
        .try_init();
    let admin: Shared = Default::default();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let admin_url = format!("http://{}", listener.local_addr().unwrap());
    let app = Router::new()
        .route("/api/{uri}", post(admin_api))
        .with_state(admin.clone());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let log_path = std::env::temp_dir().join(format!(
        "xxl-job-executor-it-{}-{}",
        std::process::id(),
        rand_suffix()
    ));
    let config = ExecutorConfig::new(&admin_url, APP, TOKEN)
        .ip("127.0.0.1".parse().unwrap())
        .port(0)
        .bind("127.0.0.1:0".parse().unwrap())
        .log_path(&log_path)
        .shutdown_timeout(Duration::from_secs(1));
    let (stop, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let run = tokio::spawn(
        Executor::new(config)
            .handler("ok", ok_job)
            .handler("fail", fail_job)
            .handler("slow", slow_job)
            .handler("panic", panic_job)
            .run(async move {
                let _ = stop_rx.await;
            }),
    );
    let executor = wait_for(|| {
        admin
            .lock()
            .unwrap()
            .registry
            .first()
            .map(|r| r.registry_value.clone())
    })
    .await;
    Env {
        admin,
        http: reqwest::Client::new(),
        executor,
        stop,
        run,
    }
}

fn rand_suffix() -> u128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos()
}

async fn wait_for<T>(mut f: impl FnMut() -> Option<T>) -> T {
    for _ in 0..100 {
        if let Some(v) = f() {
            return v;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("timed out");
}

impl Env {
    async fn call(&self, uri: &str, body: Value) -> Value {
        self.call_as(uri, body, TOKEN).await
    }

    async fn call_as(&self, uri: &str, body: Value, token: &str) -> Value {
        self.http
            .post(format!("{}{uri}", self.executor))
            .header("XXL-JOB-ACCESS-TOKEN", token)
            .header("XXL-JOB-APPNAME", APP)
            .json(&body)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap()
    }

    async fn trigger(&self, job_id: i32, handler: &str, log_id: i64, extra: Value) -> Value {
        let mut body = json!({
            "jobId": job_id, "executorHandler": handler, "executorParams": "p1",
            "executorBlockStrategy": "SERIAL_EXECUTION", "executorTimeout": 0,
            "logId": log_id, "logDateTime": chrono_now_ms(), "glueType": "BEAN", "glueSource": "",
            "glueUpdatetime": 0, "broadcastIndex": 0, "broadcastTotal": 1
        });
        if let (Some(b), Some(e)) = (body.as_object_mut(), extra.as_object()) {
            for (k, v) in e {
                b.insert(k.clone(), v.clone());
            }
        }
        self.call("trigger", body).await
    }

    async fn callback(&self, log_id: i64) -> CallbackData {
        let admin = self.admin.clone();
        wait_for(move || {
            admin
                .lock()
                .unwrap()
                .callbacks
                .iter()
                .find(|c| c.log_id == log_id)
                .cloned()
        })
        .await
    }
}

fn chrono_now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

#[tokio::test(flavor = "multi_thread")]
async fn executor_against_fake_admin() {
    let env = start().await;
    assert!(env.executor.starts_with("http://127.0.0.1:") && env.executor.ends_with('/'));
    let reg = env.admin.lock().unwrap().registry[0].clone();
    assert_eq!(
        (reg.registry_group.as_str(), reg.registry_key.as_str()),
        ("EXECUTOR", APP)
    );

    // auth and routing
    assert_eq!(env.call("beat", json!({})).await["code"], 200);
    let bad = env.call_as("beat", json!({}), "wrong").await;
    assert_eq!(
        (bad["code"].as_i64(), bad["msg"].as_str()),
        (
            Some(500),
            Some("invalid request, accessToken or appname invalid.")
        )
    );
    assert_eq!(env.call("nope", json!({})).await["code"], 500);
    assert_eq!(
        env.trigger(9, "missing", 1, json!({})).await["msg"],
        "job handler [missing] not found."
    );
    assert_eq!(
        env.trigger(9, "ok", 2, json!({"glueType": "GLUE_GROOVY"}))
            .await["code"],
        500
    );

    // success, with log lines readable through /log
    assert_eq!(env.trigger(1, "ok", 100, json!({})).await["code"], 200);
    let cb = env.callback(100).await;
    assert_eq!(
        (cb.handle_code, cb.handle_msg.as_deref()),
        (200, Some("done"))
    );
    let log = env
        .call(
            "log",
            json!({"logId": 100, "logDateTime": chrono_now_ms(), "fromLineNum": 1}),
        )
        .await;
    assert_eq!(log["code"], 200);
    let content = log["data"]["logContent"].as_str().unwrap();
    assert!(content.contains("xxl-job job execute start"), "{content}");
    assert!(content.contains("hello p1"), "{content}");
    assert!(content.contains("handleCode=200"), "{content}");
    assert!(log["data"]["toLineNum"].as_i64().unwrap() >= 3);
    let missing = env
        .call(
            "log",
            json!({"logId": 999, "logDateTime": chrono_now_ms(), "fromLineNum": 1}),
        )
        .await;
    assert_eq!(missing["data"]["isEnd"], true);

    // error and panic become code 500 with a message
    env.trigger(2, "fail", 200, json!({})).await;
    let cb = env.callback(200).await;
    assert_eq!(cb.handle_code, 500);
    assert!(cb.handle_msg.unwrap().contains("invalid digit"));
    env.trigger(3, "panic", 300, json!({})).await;
    let cb = env.callback(300).await;
    assert_eq!(
        (cb.handle_code, cb.handle_msg.as_deref()),
        (500, Some("job panicked: boom"))
    );

    // timeout: code 502
    env.trigger(4, "slow", 400, json!({"executorTimeout": 1}))
        .await;
    assert_eq!(env.callback(400).await.handle_code, 502);

    // busy job: idleBeat, discard later, repeated log id, queued run killed together with the running one
    assert_eq!(env.trigger(5, "slow", 500, json!({})).await["code"], 200);
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(env.call("idleBeat", json!({"jobId": 5})).await["code"], 500);
    assert_eq!(env.call("idleBeat", json!({"jobId": 6})).await["code"], 200);
    let discard = env
        .trigger(
            5,
            "slow",
            501,
            json!({"executorBlockStrategy": "DISCARD_LATER"}),
        )
        .await;
    assert_eq!(discard["msg"], "block strategy effect：Discard Later");
    assert_eq!(env.trigger(5, "slow", 502, json!({})).await["code"], 200);
    assert_eq!(
        env.trigger(5, "slow", 502, json!({})).await["msg"],
        "repeat trigger job, logId:502"
    );
    assert_eq!(env.call("kill", json!({"jobId": 5})).await["code"], 200);
    let running = env.callback(500).await;
    assert_eq!(
        running.handle_msg.as_deref(),
        Some("scheduling center kill job. [job running, killed]")
    );
    let queued = env.callback(502).await;
    assert_eq!(
        queued.handle_msg.as_deref(),
        Some("scheduling center kill job. [job not executed, in the job queue, killed.]")
    );
    assert_eq!(
        env.call("kill", json!({"jobId": 5})).await["msg"],
        "job thread already killed."
    );

    // cover early replaces the running run
    env.trigger(7, "slow", 700, json!({})).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(
        env.trigger(7, "ok", 701, json!({})).await["code"],
        200,
        "another handler replaces the worker"
    );
    assert_eq!(env.callback(700).await.handle_code, 500);
    assert_eq!(env.callback(701).await.handle_code, 200);
    env.trigger(8, "slow", 800, json!({})).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    env.trigger(
        8,
        "slow",
        801,
        json!({"executorBlockStrategy": "COVER_EARLY", "executorTimeout": 1}),
    )
    .await;
    let covered = env.callback(800).await;
    assert_eq!(
        covered.handle_msg.as_deref(),
        Some("block strategy effect：Cover Early [job running, killed]")
    );
    assert_eq!(env.callback(801).await.handle_code, 502);

    // shutdown: a running job is killed after shutdown_timeout, the executor unregisters
    env.trigger(10, "slow", 1000, json!({})).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    env.stop.send(()).unwrap();
    env.run.await.unwrap().unwrap();
    let a = env.admin.lock().unwrap();
    assert_eq!(a.removed.len(), 1);
    assert_eq!(a.bad_headers, 0);
    let last = a
        .callbacks
        .iter()
        .find(|c| c.log_id == 1000)
        .expect("callback flushed on shutdown");
    assert_eq!(
        last.handle_msg.as_deref(),
        Some("executor shutdown, kill the job. [job running, killed]")
    );
}
