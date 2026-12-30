# xxl-job-executor

English | [简体中文](README.zh-CN.md)

[![CI](https://github.com/suzhengit/xxl-job-executor-rust/actions/workflows/ci.yml/badge.svg)](https://github.com/suzhengit/xxl-job-executor-rust/actions/workflows/ci.yml)

An executor for [XXL-JOB](https://github.com/xuxueli/xxl-job) **3.x**, written in async Rust (tokio).

Keep xxl-job-admin for the schedules, the web console, alarms and run history, and write the jobs in Rust.
This crate does what the Java `xxl-job-core` does on the executor side:

- registers to the admin every 30 seconds and unregisters on shutdown;
- receives triggers on an embedded HTTP server (`/beat`, `/idleBeat`, `/trigger`, `/kill`, `/log`);
- runs each job id on its own worker, with the block strategies *serial*, *discard later* and *cover early*;
- enforces the job timeout (code 502) and "kill" from the console;
- writes per-run log files that the console shows while the job runs and afterwards;
- reports results in batches and saves failed reports to disk, resending them every 30 seconds and after a restart;
- cleans up old log files.

GLUE jobs (Groovy or shell code typed into the console) are not supported; only BEAN jobs.

Tested against xxl-job-admin 3.5.0: registration, manual and cron triggers, success / failure / panic, timeout,
kill from the console, log viewing in the console, unregistration on SIGTERM.
2.x admins use a different protocol and do not work with this crate.

## Usage

```toml
[dependencies]
xxl-job-executor = "0.1"
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

```rust
use xxl_job_executor::{Executor, ExecutorConfig, JobContext, JobResult};

async fn demo(ctx: JobContext) -> JobResult {
    // shown in the console under the run's execution log
    ctx.log(format!("param = {}, shard {}/{}", ctx.param(), ctx.shard_index(), ctx.shard_total()));
    let n: u32 = ctx.param().parse()?; // any error fails the run with its message (code 500)
    ctx.set_result_msg(format!("processed {n}"));
    Ok(())
}

#[tokio::main]
async fn main() -> Result<(), xxl_job_executor::Error> {
    let config = ExecutorConfig::new(
        "http://xxl-job-admin:8080",   // xxl.job.admin.addresses (comma-separated for several)
        "my-executor",                 // AppName of the executor group in the console
        "my-token",                    // AccessToken of that executor group
    )
    .port(9999)
    .log_path("/data/applogs/xxl-job/jobhandler");

    Executor::new(config)
        .handler("demoJobHandler", demo) // "JobHandler" of a BEAN job in the console
        .run(xxl_job_executor::shutdown_signal()) // Ctrl-C or SIGTERM
        .await
}
```

Handlers are `async fn(JobContext) -> JobResult`. `JobResult` is `Result<(), Box<dyn Error + Send + Sync>>`,
so `?` works with standard errors, `anyhow::Error` and strings (`Err("message".into())`).
A panic fails the run with the panic message instead of taking the executor down.

Run the bundled example against the sample data of a fresh admin (`xxl-job-executor-sample`, `default_token`,
`demoJobHandler`):

```sh
XXL_JOB_ADMIN=http://127.0.0.1:8080 cargo run --example demo
```

## Configuration

| `ExecutorConfig` | Java property | Default |
|---|---|---|
| `new(admin_addresses, app_name, access_token)` | `xxl.job.admin.addresses`, `xxl.job.executor.appname`, `xxl.job.executor.accessToken` | required |
| `admin_timeout` | `xxl.job.admin.timeout` | 3 s |
| `ip` | `xxl.job.executor.ip` | local address used to reach the first admin |
| `port` | `xxl.job.executor.port` | 9999 |
| `address` | `xxl.job.executor.address` | `http://{ip}:{port}/` |
| `bind` | | `0.0.0.0:{port}` |
| `log_path` | `xxl.job.executor.logpath` | `/data/applogs/xxl-job/jobhandler` |
| `log_retention_days` | `xxl.job.executor.logretentiondays` | 30 (below 3: never clean) |
| `shutdown_timeout` | | 10 s |

The admin calls the executor at the registered address, so it must be reachable from the admin.
In Kubernetes register the Pod IP:

```yaml
env:
  - name: POD_IP
    valueFrom: {fieldRef: {fieldPath: status.podIP}}
```

```rust
let config = config.ip(std::env::var("POD_IP")?.parse()?);
```

Several replicas can register under the same AppName; the route strategy of each job in the console decides
which replica runs it (first, round robin, sharding broadcast and so on).

Log file dates and the cron expressions in the admin follow local time; set `TZ` in containers the same way as the admin.

HTTPS to the admin needs the `rustls` or `native-tls` feature.

## Shutdown

When the future passed to `run` completes, the executor unregisters, stops its HTTP server, waits up to
`shutdown_timeout` for running and queued runs, kills the rest (reported as failed) and sends the remaining results.
Results that cannot be sent are kept under `<log_path>/callbacklogs/` and sent after the next start.

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or [MIT license](LICENSE-MIT) at your option.

XXL-JOB is a project of [xuxueli](https://github.com/xuxueli/xxl-job); this crate is an independent implementation of
its executor protocol.
