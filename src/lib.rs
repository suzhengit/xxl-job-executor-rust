//! An executor for [XXL-JOB](https://github.com/xuxueli/xxl-job) 3.x written in async Rust.
//!
//! xxl-job-admin (the scheduling center) keeps the schedules, the web console and the run history; this crate is the
//! other half that the Java `xxl-job-core` provides: it registers to the admin, receives triggers on an embedded HTTP
//! server, runs your async handlers and reports the results back.
//!
//! ```no_run
//! use xxl_job_executor::{Executor, ExecutorConfig, JobContext, JobResult};
//!
//! async fn demo(ctx: JobContext) -> JobResult {
//!     ctx.log(format!("param = {}, shard {}/{}", ctx.param(), ctx.shard_index(), ctx.shard_total()));
//!     if ctx.param() == "fail" {
//!         return Err("asked to fail".into());
//!     }
//!     Ok(())
//! }
//!
//! #[tokio::main]
//! async fn main() -> Result<(), xxl_job_executor::Error> {
//!     let config = ExecutorConfig::new("http://127.0.0.1:8080", "xxl-job-executor-sample", "default_token").port(9999);
//!     Executor::new(config)
//!         .handler("demoJobHandler", demo)
//!         .run(xxl_job_executor::shutdown_signal())
//!         .await
//! }
//! ```
//!
//! Supported: BEAN jobs, the three block strategies (serial, discard later, cover early), job timeout, kill from the
//! console, sharding broadcast parameters, per-run log files shown in the console, callback retry across restarts,
//! log file retention. Not supported: GLUE (Groovy / script) jobs, which run code typed into the console.
//!
//! Protocol: xxl-job-admin 3.x (tested against 3.5.0). 2.x admins use different endpoints and are not supported.

mod admin;
mod callback;
mod config;
mod context;
mod executor;
mod joblog;
pub mod model;
mod server;
mod worker;

pub use config::ExecutorConfig;
pub use context::{BoxError, JobContext, JobHandler, JobResult};
pub use executor::{Executor, shutdown_signal};

/// Errors from starting or running the executor. Job failures are not errors here; they go to the admin.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("invalid config: {0}")]
    Config(String),
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error("http client: {0}")]
    Http(reqwest::Error),
    #[error("embedded server: {0}")]
    Server(String),
}
