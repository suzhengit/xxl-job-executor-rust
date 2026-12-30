use std::future::Future;
use std::panic::Location;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::{Arc, Mutex};

use crate::joblog;
use crate::model::TriggerRequest;

/// Error type of a job handler. Anything that converts into a boxed error works with `?`
/// (`std` errors, `anyhow::Error`, `String`, `&str` through `.into()`).
pub type BoxError = Box<dyn std::error::Error + Send + Sync + 'static>;

/// What a job handler returns. `Ok(())` reports success (code 200); `Err(e)` reports failure (code 500)
/// with `e` as the message shown in the admin.
pub type JobResult = Result<(), BoxError>;

/// One run of a job: its parameters, sharding info and the run's log file.
///
/// Cheap to clone; clones share the same run.
#[derive(Clone)]
pub struct JobContext {
    inner: Arc<Inner>,
}

struct Inner {
    job_id: i32,
    handler: String,
    param: String,
    log_id: i64,
    log_date_time: i64,
    shard_index: i32,
    shard_total: i32,
    log_file: PathBuf,
    thread: String,
    result_msg: Mutex<Option<String>>,
}

impl JobContext {
    pub(crate) fn new(req: &TriggerRequest, log_file: PathBuf) -> Self {
        Self {
            inner: Arc::new(Inner {
                job_id: req.job_id,
                handler: req.executor_handler.clone().unwrap_or_default(),
                param: req.executor_params.clone().unwrap_or_default(),
                log_id: req.log_id,
                log_date_time: req.log_date_time,
                shard_index: req.broadcast_index,
                shard_total: req.broadcast_total,
                log_file,
                thread: format!("xxl-job, JobThread-{}", req.job_id),
                result_msg: Mutex::new(None),
            }),
        }
    }

    /// Job id in the admin.
    pub fn job_id(&self) -> i32 {
        self.inner.job_id
    }

    /// Name of the handler (the "JobHandler" field in the admin).
    pub fn handler(&self) -> &str {
        &self.inner.handler
    }

    /// The job parameter configured in the admin ("任务参数"), empty when not set.
    pub fn param(&self) -> &str {
        &self.inner.param
    }

    /// Id of this run (the admin's log id).
    pub fn log_id(&self) -> i64 {
        self.inner.log_id
    }

    /// Trigger time of this run, Unix milliseconds.
    pub fn log_date_time(&self) -> i64 {
        self.inner.log_date_time
    }

    /// Shard index for the "sharding broadcast" route strategy, 0-based. 0 otherwise.
    pub fn shard_index(&self) -> i32 {
        self.inner.shard_index
    }

    /// Shard count for the "sharding broadcast" route strategy. 1 otherwise.
    pub fn shard_total(&self) -> i32 {
        self.inner.shard_total
    }

    /// Path of this run's log file.
    pub fn log_file(&self) -> &std::path::Path {
        &self.inner.log_file
    }

    /// Appends a line to this run's log, which the admin shows under "执行日志" / "Execution log".
    #[track_caller]
    pub fn log(&self, message: impl AsRef<str>) {
        joblog::append(
            &self.inner.log_file,
            Location::caller(),
            &self.inner.thread,
            message.as_ref(),
        );
    }

    /// Message reported with a successful result (shown as the execution remark in the admin).
    pub fn set_result_msg(&self, msg: impl Into<String>) {
        *self
            .inner
            .result_msg
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(msg.into());
    }

    pub(crate) fn take_result_msg(&self) -> Option<String> {
        self.inner
            .result_msg
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
    }
}

impl std::fmt::Debug for JobContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("JobContext")
            .field("job_id", &self.inner.job_id)
            .field("handler", &self.inner.handler)
            .field("param", &self.inner.param)
            .field("log_id", &self.inner.log_id)
            .field("shard_index", &self.inner.shard_index)
            .field("shard_total", &self.inner.shard_total)
            .finish()
    }
}

pub(crate) type BoxFuture = Pin<Box<dyn Future<Output = JobResult> + Send + 'static>>;

/// A job handler. Implemented for every `Fn(JobContext) -> impl Future<Output = JobResult>`,
/// so an `async fn my_job(ctx: JobContext) -> JobResult` can be registered directly.
pub trait JobHandler: Send + Sync + 'static {
    /// Runs the job once.
    fn call(&self, ctx: JobContext) -> Pin<Box<dyn Future<Output = JobResult> + Send + 'static>>;
}

impl<F, Fut> JobHandler for F
where
    F: Fn(JobContext) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = JobResult> + Send + 'static,
{
    fn call(&self, ctx: JobContext) -> BoxFuture {
        Box::pin((self)(ctx))
    }
}
