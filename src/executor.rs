use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use tokio::net::TcpListener;
use tokio::sync::Notify;

use crate::Error;
use crate::admin::AdminClient;
use crate::callback;
use crate::config::ExecutorConfig;
use crate::context::JobHandler;
use crate::joblog::LogStore;
use crate::model::RegistryRequest;
use crate::server::{self, AppState};
use crate::worker::{Handlers, Workers};

/// Registry heartbeat, the same 30 seconds as the Java executor (`Const.BEAT_TIMEOUT`).
const BEAT: Duration = Duration::from_secs(30);
const DAY: Duration = Duration::from_secs(24 * 60 * 60);

/// An xxl-job executor: register handlers, then [`run`](Executor::run) it.
///
/// ```no_run
/// use xxl_job_executor::{Executor, ExecutorConfig, JobContext, JobResult};
///
/// async fn demo(ctx: JobContext) -> JobResult {
///     ctx.log(format!("param: {}", ctx.param()));
///     Ok(())
/// }
///
/// # async fn start() -> Result<(), xxl_job_executor::Error> {
/// Executor::new(ExecutorConfig::new("http://127.0.0.1:8080", "xxl-job-executor-sample", "default_token"))
///     .handler("demoJobHandler", demo)
///     .run(xxl_job_executor::shutdown_signal())
///     .await
/// # }
/// ```
pub struct Executor {
    config: ExecutorConfig,
    handlers: Handlers,
}

impl Executor {
    pub fn new(config: ExecutorConfig) -> Self {
        Self {
            config,
            handlers: Handlers::new(),
        }
    }

    /// Registers a handler under `name`, the "JobHandler" configured for BEAN jobs in the admin.
    /// A later registration with the same name replaces the earlier one.
    pub fn handler(mut self, name: impl Into<String>, handler: impl JobHandler) -> Self {
        self.handlers.insert(name.into(), Arc::new(handler));
        self
    }

    /// Starts the embedded server, registers to the admin every 30 seconds and runs triggered jobs
    /// until `shutdown` completes. Then it unregisters, stops the server, waits for running jobs
    /// (see [`ExecutorConfig::shutdown_timeout`]) and sends the remaining results to the admin.
    pub async fn run(self, shutdown: impl Future<Output = ()>) -> Result<(), Error> {
        let cfg = self.config;
        cfg.validate()?;
        let logs = LogStore::new(&cfg.log_path)?;
        let admin = AdminClient::new(
            cfg.admin_addresses.clone(),
            cfg.access_token.clone(),
            cfg.app_name.clone(),
            cfg.admin_timeout,
        )
        .map_err(Error::Http)?;
        let listener = TcpListener::bind(cfg.bind_addr()).await?;
        let port = listener.local_addr()?.port();
        let registry = RegistryRequest {
            registry_group: "EXECUTOR".into(),
            registry_key: cfg.app_name.clone(),
            registry_value: cfg.registry_address(port),
        };

        let (callbacks, callback_rx) = callback::channel();
        let callback_task = tokio::spawn(callback::run(callback_rx, admin.clone(), logs.clone()));
        let workers = Arc::new(Workers::new(self.handlers, logs.clone(), callbacks.clone()));
        let state = Arc::new(AppState {
            token: cfg.access_token.clone(),
            app_name: cfg.app_name.clone(),
            workers: workers.clone(),
            logs: logs.clone(),
        });

        let stop_server = Arc::new(Notify::new());
        let stop = stop_server.clone();
        let server = tokio::spawn(async move {
            axum::serve(listener, server::router(state))
                .with_graceful_shutdown(async move { stop.notified().await })
                .await
        });
        tracing::info!(port, address = %registry.registry_value, app = %cfg.app_name, "xxl-job executor started");

        let registry_task = {
            let (admin, registry) = (admin.clone(), registry.clone());
            tokio::spawn(async move {
                let mut tick = tokio::time::interval(BEAT);
                let mut ok = false;
                loop {
                    tick.tick().await;
                    match admin.registry(&registry).await {
                        Ok(()) if !ok => {
                            ok = true;
                            tracing::info!(address = %registry.registry_value, "xxl-job registry success");
                        }
                        Ok(()) => {}
                        Err(e) => {
                            ok = false;
                            tracing::warn!(error = %e, "xxl-job registry failed");
                        }
                    }
                }
            })
        };
        let retry_task = {
            let (admin, logs) = (admin.clone(), logs.clone());
            tokio::spawn(async move {
                let mut tick = tokio::time::interval(callback::RETRY_INTERVAL);
                loop {
                    tick.tick().await;
                    callback::retry_saved(&admin, &logs).await;
                }
            })
        };
        let clean_task = {
            let (logs, days) = (logs.clone(), cfg.log_retention_days);
            tokio::spawn(async move {
                let mut tick = tokio::time::interval(DAY);
                loop {
                    tick.tick().await;
                    let logs = logs.clone();
                    let _ = tokio::task::spawn_blocking(move || logs.clean(days)).await;
                }
            })
        };

        let server_failed = tokio::select! {
            _ = shutdown => None,
            r = &mut Box::pin(wait_server(&server)) => Some(r),
        };

        tracing::info!("xxl-job executor stopping");
        registry_task.abort();
        retry_task.abort();
        clean_task.abort();
        match admin.registry_remove(&registry).await {
            Ok(()) => tracing::info!("xxl-job registry removed"),
            Err(e) => tracing::warn!(error = %e, "xxl-job registry remove failed"),
        }
        stop_server.notify_one();
        let served = server.await;
        workers.shutdown(cfg.shutdown_timeout).await;
        // results that cannot be sent now are saved under callbacklogs/ and resent on the next start
        let _ = tokio::time::timeout(cfg.admin_timeout * 2, callbacks.flush()).await;
        callback_task.abort();
        tracing::info!("xxl-job executor stopped");

        if let Some(msg) = server_failed {
            return Err(Error::Server(msg));
        }
        match served {
            Ok(Ok(())) => Ok(()),
            Ok(Err(e)) => Err(Error::Io(e)),
            Err(e) => Err(Error::Server(e.to_string())),
        }
    }
}

/// Resolves only if the server task ends by itself (it should not before shutdown).
async fn wait_server(server: &tokio::task::JoinHandle<std::io::Result<()>>) -> String {
    loop {
        if server.is_finished() {
            return "embedded server stopped unexpectedly".into();
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

/// Completes on Ctrl-C, or SIGTERM on Unix (what Kubernetes sends when it stops a Pod).
pub async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let term = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut s) => {
                s.recv().await;
            }
            Err(_) => std::future::pending::<()>().await,
        }
    };
    #[cfg(not(unix))]
    let term = std::future::pending::<()>();
    tokio::select! {
        _ = ctrl_c => {},
        _ = term => {},
    }
}
