//! Executor for the sample data that ships with xxl-job-admin 3.x (executor `xxl-job-executor-sample`,
//! token `default_token`, job handler `demoJobHandler`).
//!
//! ```sh
//! XXL_JOB_ADMIN=http://127.0.0.1:8080 RUST_LOG=info cargo run --example demo
//! ```
//!
//! Environment: `XXL_JOB_ADMIN`, `XXL_JOB_APPNAME`, `XXL_JOB_TOKEN`, `XXL_JOB_PORT`, `XXL_JOB_IP`,
//! `XXL_JOB_ADDRESS`, `XXL_JOB_LOG_PATH`.

use std::time::Duration;

use xxl_job_executor::{Executor, ExecutorConfig, JobContext, JobResult};

/// Logs the parameter. Parameter `fail` makes it fail, `sleep=<seconds>` makes it run that long.
async fn demo(ctx: JobContext) -> JobResult {
    ctx.log(format!(
        "XXL-JOB, Hello World. param = {:?}, shard {}/{}",
        ctx.param(),
        ctx.shard_index(),
        ctx.shard_total()
    ));
    if ctx.param() == "fail" {
        return Err("asked to fail".into());
    }
    if let Some(secs) = ctx.param().strip_prefix("sleep=") {
        let secs: u64 = secs.parse()?;
        for i in 1..=secs {
            tokio::time::sleep(Duration::from_secs(1)).await;
            ctx.log(format!("beat {i}/{secs}"));
        }
    }
    ctx.set_result_msg("hello from rust");
    Ok(())
}

#[tokio::main]
async fn main() -> Result<(), xxl_job_executor::Error> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();
    let env = |k: &str, d: &str| std::env::var(k).unwrap_or_else(|_| d.to_string());
    let mut config = ExecutorConfig::new(
        env("XXL_JOB_ADMIN", "http://127.0.0.1:8080"),
        env("XXL_JOB_APPNAME", "xxl-job-executor-sample"),
        env("XXL_JOB_TOKEN", "default_token"),
    )
    .port(env("XXL_JOB_PORT", "9999").parse().expect("XXL_JOB_PORT"))
    .log_path(env("XXL_JOB_LOG_PATH", "/tmp/xxl-job/jobhandler"));
    if let Ok(ip) = std::env::var("XXL_JOB_IP") {
        config = config.ip(ip.parse().expect("XXL_JOB_IP"));
    }
    if let Ok(address) = std::env::var("XXL_JOB_ADDRESS") {
        config = config.address(address);
    }
    Executor::new(config)
        .handler("demoJobHandler", demo)
        .run(xxl_job_executor::shutdown_signal())
        .await
}
