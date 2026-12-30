//! One worker task per job id, the counterpart of the Java executor's `JobThread`: runs that job's triggers one at a
//! time, applies the block strategy, the timeout and kill, and reports every result through the callback queue.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;

use crate::callback::CallbackSender;
use crate::context::{BoxError, JobContext, JobHandler};
use crate::joblog::LogStore;
use crate::model::{
    ApiResponse, CODE_FAIL, CODE_SUCCESS, CODE_TIMEOUT, CallbackData, TriggerRequest,
};

/// A worker with nothing to do exits after this many empty polls of [`POLL`] (about 90 seconds, as in Java).
const IDLE_LIMIT: u32 = 30;
const POLL: Duration = Duration::from_secs(3);
const MAX_MSG_CHARS: usize = 50_000;

pub(crate) type Handlers = HashMap<String, Arc<dyn JobHandler>>;

pub(crate) struct Workers {
    shared: Arc<Shared>,
}

struct Shared {
    handlers: Handlers,
    logs: LogStore,
    callbacks: CallbackSender,
    map: Mutex<HashMap<i32, Worker>>,
    next_id: AtomicU64,
}

struct Worker {
    id: u64,
    handler: String,
    tx: mpsc::UnboundedSender<TriggerRequest>,
    state: Arc<State>,
    stop: watch::Sender<Option<String>>,
    join: JoinHandle<()>,
}

#[derive(Default)]
struct State {
    running: AtomicBool,
    queued: AtomicUsize,
    log_ids: Mutex<HashSet<i64>>,
}

impl State {
    fn busy(&self) -> bool {
        self.running.load(Ordering::SeqCst) || self.queued.load(Ordering::SeqCst) > 0
    }
}

impl Worker {
    fn stop(self, reason: &str) -> JoinHandle<()> {
        let _ = self.stop.send(Some(reason.to_string()));
        self.join
    }
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

impl Workers {
    pub(crate) fn new(handlers: Handlers, logs: LogStore, callbacks: CallbackSender) -> Self {
        Self {
            shared: Arc::new(Shared {
                handlers,
                logs,
                callbacks,
                map: Mutex::new(HashMap::new()),
                next_id: AtomicU64::new(1),
            }),
        }
    }

    pub(crate) fn trigger(&self, req: TriggerRequest) -> ApiResponse<String> {
        let glue = req.glue_type.as_deref().unwrap_or("");
        if glue != "BEAN" {
            return ApiResponse::fail(format!(
                "glueType[{glue}] is not supported by this executor (only BEAN)."
            ));
        }
        let name = req.executor_handler.clone().unwrap_or_default();
        let Some(handler) = self.shared.handlers.get(&name).cloned() else {
            return ApiResponse::fail(format!("job handler [{name}] not found."));
        };
        let mut map = lock(&self.shared.map);
        let mut replaced = None;
        if let Some(w) = map.get(&req.job_id) {
            if w.handler != name {
                replaced =
                    Some("change jobhandler or glue type, and terminate the old job thread.");
            } else {
                match req.executor_block_strategy.as_deref() {
                    Some("DISCARD_LATER") if w.state.busy() => {
                        return ApiResponse::fail("block strategy effect：Discard Later");
                    }
                    Some("COVER_EARLY") if w.state.busy() => {
                        replaced = Some("block strategy effect：Cover Early")
                    }
                    _ => {}
                }
            }
        }
        if let Some(reason) = replaced {
            if let Some(old) = map.remove(&req.job_id) {
                tracing::info!(job_id = req.job_id, reason, "xxl-job replace job worker");
                old.stop(reason);
            }
        }
        let worker = map
            .entry(req.job_id)
            .or_insert_with(|| spawn(&self.shared, req.job_id, name, handler));
        if !lock(&worker.state.log_ids).insert(req.log_id) {
            return ApiResponse::fail(format!("repeat trigger job, logId:{}", req.log_id));
        }
        worker.state.queued.fetch_add(1, Ordering::SeqCst);
        if worker.tx.send(req).is_err() {
            worker.state.queued.fetch_sub(1, Ordering::SeqCst);
            return ApiResponse::fail("job worker is stopping, try again.");
        }
        ApiResponse::success()
    }

    pub(crate) fn idle_beat(&self, job_id: i32) -> ApiResponse<String> {
        match lock(&self.shared.map).get(&job_id) {
            Some(w) if w.state.busy() => {
                ApiResponse::fail("job thread is running or has trigger queue.")
            }
            _ => ApiResponse::success(),
        }
    }

    pub(crate) fn kill(&self, job_id: i32) -> ApiResponse<String> {
        match lock(&self.shared.map).remove(&job_id) {
            Some(w) => {
                w.stop("scheduling center kill job.");
                ApiResponse::success()
            }
            None => ApiResponse::success_msg("job thread already killed."),
        }
    }

    /// Waits up to `timeout` for running and queued runs, then kills what is left. Every run gets a callback.
    pub(crate) async fn shutdown(&self, timeout: Duration) {
        let deadline = tokio::time::Instant::now() + timeout;
        while tokio::time::Instant::now() < deadline
            && lock(&self.shared.map).values().any(|w| w.state.busy())
        {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let workers: Vec<Worker> = lock(&self.shared.map).drain().map(|(_, w)| w).collect();
        let joins: Vec<_> = workers
            .into_iter()
            .map(|w| w.stop("executor shutdown, kill the job."))
            .collect();
        for j in joins {
            let _ = j.await;
        }
    }
}

fn spawn(
    shared: &Arc<Shared>,
    job_id: i32,
    handler_name: String,
    handler: Arc<dyn JobHandler>,
) -> Worker {
    let id = shared.next_id.fetch_add(1, Ordering::SeqCst);
    let (tx, rx) = mpsc::unbounded_channel();
    let (stop, stop_rx) = watch::channel(None);
    let state = Arc::new(State::default());
    let join = tokio::spawn(run(
        Arc::downgrade(shared),
        id,
        job_id,
        handler,
        rx,
        stop_rx,
        state.clone(),
    ));
    Worker {
        id,
        handler: handler_name,
        tx,
        state,
        stop,
        join,
    }
}

async fn run(
    shared: std::sync::Weak<Shared>,
    id: u64,
    job_id: i32,
    handler: Arc<dyn JobHandler>,
    mut rx: mpsc::UnboundedReceiver<TriggerRequest>,
    mut stop: watch::Receiver<Option<String>>,
    state: Arc<State>,
) {
    let Some(s) = shared.upgrade() else { return };
    let (logs, callbacks) = (s.logs.clone(), s.callbacks.clone());
    drop(s);
    let mut idle = 0;
    loop {
        let next = tokio::select! {
            biased;
            _ = stop.changed() => break,
            r = tokio::time::timeout(POLL, rx.recv()) => r,
        };
        let req = match next {
            Ok(Some(req)) => req,
            Ok(None) => break,
            Err(_) => {
                idle += 1;
                if idle > IDLE_LIMIT && remove_if_idle(&shared, job_id, id) {
                    tracing::debug!(job_id, "xxl-job job worker idle, removed");
                    break;
                }
                continue;
            }
        };
        idle = 0;
        lock(&state.log_ids).remove(&req.log_id);
        state.running.store(true, Ordering::SeqCst);
        state.queued.fetch_sub(1, Ordering::SeqCst);
        let killed = run_one(&handler, &logs, &callbacks, req, &mut stop).await;
        state.running.store(false, Ordering::SeqCst);
        if killed {
            break;
        }
    }
    let reason = stop
        .borrow()
        .clone()
        .unwrap_or_else(|| "job worker stopped.".into());
    rx.close();
    while let Ok(req) = rx.try_recv() {
        state.queued.fetch_sub(1, Ordering::SeqCst);
        callbacks.push(CallbackData {
            log_id: req.log_id,
            log_date_time: req.log_date_time,
            handle_code: CODE_FAIL,
            handle_msg: Some(format!(
                "{reason} [job not executed, in the job queue, killed.]"
            )),
        });
    }
}

fn remove_if_idle(shared: &std::sync::Weak<Shared>, job_id: i32, id: u64) -> bool {
    let Some(s) = shared.upgrade() else {
        return true;
    };
    let mut map = lock(&s.map);
    match map.get(&job_id) {
        Some(w) if w.id == id && !w.state.busy() => {
            map.remove(&job_id);
            true
        }
        Some(w) if w.id == id => false,
        // replaced or killed already: this worker is not reachable any more
        _ => true,
    }
}

/// Runs one trigger and pushes its callback. Returns true when the worker was stopped during the run.
async fn run_one(
    handler: &Arc<dyn JobHandler>,
    logs: &LogStore,
    callbacks: &CallbackSender,
    req: TriggerRequest,
    stop: &mut watch::Receiver<Option<String>>,
) -> bool {
    let ctx = JobContext::new(&req, logs.file_for(req.log_date_time, req.log_id));
    ctx.log(format!(
        "<br>----------- xxl-job job execute start -----------<br>----------- Param:{}",
        ctx.param()
    ));
    let task = tokio::spawn(handler.call(ctx.clone()));
    let abort = task.abort_handle();
    let timeout = u64::try_from(req.executor_timeout)
        .ok()
        .filter(|t| *t > 0)
        .map(Duration::from_secs);
    let finished = async {
        match timeout {
            Some(t) => tokio::time::timeout(t, task).await.ok(),
            None => Some(task.await),
        }
    };
    let outcome = tokio::select! {
        r = finished => Some(r),
        _ = stop.changed() => None,
    };
    let (code, msg, killed) = match outcome {
        None => {
            abort.abort();
            let reason = stop.borrow().clone().unwrap_or_default();
            ctx.log(format!(
                "<br>----------- JobThread toStop, stopReason:{reason}"
            ));
            (
                CODE_FAIL,
                Some(format!("{reason} [job running, killed]")),
                true,
            )
        }
        Some(None) => {
            abort.abort();
            ctx.log("<br>----------- xxl-job job execute timeout");
            (
                CODE_TIMEOUT,
                Some("job execute timeout ".to_string()),
                false,
            )
        }
        Some(Some(Ok(Ok(())))) => (CODE_SUCCESS, ctx.take_result_msg(), false),
        Some(Some(Ok(Err(e)))) => {
            let msg = error_chain(&e);
            ctx.log(format!("<br>----------- JobThread Exception:{msg}<br>----------- xxl-job job execute end(error) -----------"));
            (CODE_FAIL, Some(msg), false)
        }
        Some(Some(Err(join))) => {
            let msg = if join.is_panic() {
                format!("job panicked: {}", panic_message(join.into_panic()))
            } else {
                join.to_string()
            };
            ctx.log(format!("<br>----------- JobThread Exception:{msg}<br>----------- xxl-job job execute end(error) -----------"));
            (CODE_FAIL, Some(msg), false)
        }
    };
    let msg = msg.map(|m| match m.char_indices().nth(MAX_MSG_CHARS) {
        Some((i, _)) => format!("{}...", &m[..i]),
        None => m,
    });
    if !killed {
        ctx.log(format!(
            "<br>----------- xxl-job job execute end(finish) -----------<br>----------- Result: handleCode={code}, handleMsg = {}",
            msg.as_deref().unwrap_or("null")
        ));
    }
    callbacks.push(CallbackData {
        log_id: req.log_id,
        log_date_time: req.log_date_time,
        handle_code: code,
        handle_msg: msg,
    });
    killed
}

fn error_chain(e: &BoxError) -> String {
    let mut s = e.to_string();
    let mut source = e.source();
    while let Some(c) = source {
        let part = c.to_string();
        if !s.contains(&part) {
            s.push_str(": ");
            s.push_str(&part);
        }
        source = c.source();
    }
    s
}

fn panic_message(p: Box<dyn std::any::Any + Send>) -> String {
    p.downcast_ref::<&str>()
        .map(|s| s.to_string())
        .or_else(|| p.downcast_ref::<String>().cloned())
        .unwrap_or_else(|| "unknown panic".into())
}
