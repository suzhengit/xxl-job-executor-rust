# xxl-job-executor

[English](README.md) | 简体中文

[![CI](https://github.com/suzhengit/xxl-job-executor-rust/actions/workflows/ci.yml/badge.svg)](https://github.com/suzhengit/xxl-job-executor-rust/actions/workflows/ci.yml)

用异步 Rust（tokio）写的 [XXL-JOB](https://github.com/xuxueli/xxl-job) **3.x** 执行器。

调度中心 xxl-job-admin 照常用：调度配置、管理页面、告警、执行记录都在它那里，任务用 Rust 写。
这个 crate 做的是 Java `xxl-job-core` 在执行器这一侧做的事：

- 每 30 秒向调度中心注册一次，退出时注销；
- 内嵌 HTTP 服务接收调度请求（`/beat`、`/idleBeat`、`/trigger`、`/kill`、`/log`）；
- 每个任务 ID 一个 worker，支持三种阻塞处理策略：单机串行、丢弃后续调度、覆盖之前调度；
- 任务超时（结果码 502），在管理页面上终止任务；
- 每次执行写一个日志文件，任务运行中和结束后都能在管理页面上查看；
- 执行结果批量回调给调度中心，回调失败存到磁盘，每 30 秒重发一次，重启后也会补发；
- 定期清理旧的日志文件。

不支持 GLUE 任务（在管理页面里直接写 Groovy、Shell 代码的那种），只支持 BEAN 任务。

和 xxl-job-admin 3.5.0 联调过：注册、手动触发、cron 调度、成功 / 失败 / panic、超时、管理页面终止任务、
管理页面查看日志、收到 SIGTERM 时注销。2.x 的调度中心协议不同，不能用这个 crate。

## 用法

```toml
[dependencies]
xxl-job-executor = "0.1"
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

```rust
use xxl_job_executor::{Executor, ExecutorConfig, JobContext, JobResult};

async fn demo(ctx: JobContext) -> JobResult {
    // 写进这次执行的日志，管理页面上能看到
    ctx.log(format!("param = {}, shard {}/{}", ctx.param(), ctx.shard_index(), ctx.shard_total()));
    let n: u32 = ctx.param().parse()?; // 任何错误都会让这次执行失败（结果码 500），错误信息就是执行备注
    ctx.set_result_msg(format!("processed {n}"));
    Ok(())
}

#[tokio::main]
async fn main() -> Result<(), xxl_job_executor::Error> {
    let config = ExecutorConfig::new(
        "http://xxl-job-admin:8080",   // xxl.job.admin.addresses（多个用逗号分隔）
        "my-executor",                 // 管理页面里执行器的 AppName
        "my-token",                    // 这个执行器的 AccessToken
    )
    .port(9999)
    .log_path("/data/applogs/xxl-job/jobhandler");

    Executor::new(config)
        .handler("demoJobHandler", demo) // 管理页面里 BEAN 任务的 JobHandler
        .run(xxl_job_executor::shutdown_signal()) // Ctrl-C 或 SIGTERM 时退出
        .await
}
```

任务就是一个 `async fn(JobContext) -> JobResult`。`JobResult` 是 `Result<(), Box<dyn Error + Send + Sync>>`，
所以 `?` 可以直接用在标准库的错误、`anyhow::Error` 和字符串（`Err("原因".into())`）上。
任务里 panic 只会让这次执行失败，错误信息是 panic 的内容，执行器本身不会挂。

自带的例子可以直接连一个新装的调度中心，用它的示例数据（执行器 `xxl-job-executor-sample`、token `default_token`、
JobHandler `demoJobHandler`）：

```sh
XXL_JOB_ADMIN=http://127.0.0.1:8080 cargo run --example demo
```

## 配置

| `ExecutorConfig` | 对应的 Java 配置 | 默认值 |
|---|---|---|
| `new(admin_addresses, app_name, access_token)` | `xxl.job.admin.addresses`、`xxl.job.executor.appname`、`xxl.job.executor.accessToken` | 必填 |
| `admin_timeout` | `xxl.job.admin.timeout` | 3 秒 |
| `ip` | `xxl.job.executor.ip` | 本机访问第一个调度中心时用的地址 |
| `port` | `xxl.job.executor.port` | 9999 |
| `address` | `xxl.job.executor.address` | `http://{ip}:{port}/` |
| `bind` | | `0.0.0.0:{port}` |
| `log_path` | `xxl.job.executor.logpath` | `/data/applogs/xxl-job/jobhandler` |
| `log_retention_days` | `xxl.job.executor.logretentiondays` | 30（小于 3 表示不清理） |
| `shutdown_timeout` | | 10 秒 |

调度中心按执行器注册的地址来调用它，所以这个地址要能从调度中心访问到。在 Kubernetes 里注册 Pod IP：

```yaml
env:
  - name: POD_IP
    valueFrom: {fieldRef: {fieldPath: status.podIP}}
```

```rust
let config = config.ip(std::env::var("POD_IP")?.parse()?);
```

同一个 AppName 可以注册多个副本，由管理页面里每个任务的路由策略决定哪个副本执行（第一个、轮询、分片广播等）。

日志文件按本地时间分日期目录，调度中心的 cron 也按本地时间算；容器里的 `TZ` 要和调度中心设成一样。

调度中心走 HTTPS 时，要打开 `rustls` 或 `native-tls` feature。

## 退出

传给 `run` 的 future 完成后，执行器先注销、停掉 HTTP 服务，再最多等 `shutdown_timeout` 让正在执行和排队的任务跑完，
没跑完的终止掉（按失败上报），最后把剩下的结果回调给调度中心。
发不出去的结果留在 `<log_path>/callbacklogs/`，下次启动后补发。

## 许可证

可以任选 [Apache License, Version 2.0](LICENSE-APACHE) 或 [MIT license](LICENSE-MIT)。

XXL-JOB 是 [xuxueli](https://github.com/xuxueli/xxl-job) 的项目；这个 crate 是独立实现的执行器协议，不是官方项目。
