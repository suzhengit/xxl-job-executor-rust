use std::net::{IpAddr, SocketAddr, UdpSocket};
use std::path::PathBuf;
use std::time::Duration;

use crate::Error;

/// Executor settings. The names follow the Java executor's `xxl.job.*` properties.
///
/// ```
/// use xxl_job_executor::ExecutorConfig;
///
/// let config = ExecutorConfig::new("http://127.0.0.1:8080", "my-executor", "default_token")
///     .port(9999)
///     .log_path("/tmp/xxl-job/jobhandler");
/// ```
#[derive(Debug, Clone)]
pub struct ExecutorConfig {
    pub(crate) admin_addresses: Vec<String>,
    pub(crate) app_name: String,
    pub(crate) access_token: String,
    pub(crate) admin_timeout: Duration,
    pub(crate) ip: Option<IpAddr>,
    pub(crate) port: u16,
    pub(crate) bind: Option<SocketAddr>,
    pub(crate) address: Option<String>,
    pub(crate) log_path: PathBuf,
    pub(crate) log_retention_days: u32,
    pub(crate) shutdown_timeout: Duration,
}

impl ExecutorConfig {
    /// `admin_addresses`: one or more admin base URLs separated by commas, e.g. `http://xxl-job-admin:8080`
    /// (`xxl.job.admin.addresses`; 3.x admin has no `/xxl-job-admin` context path by default).
    /// `app_name`: `xxl.job.executor.appname`, the AppName of the executor group in the admin.
    /// `access_token`: the AccessToken of that executor group (3.x has one token per executor group).
    pub fn new(
        admin_addresses: impl AsRef<str>,
        app_name: impl Into<String>,
        access_token: impl Into<String>,
    ) -> Self {
        Self {
            admin_addresses: admin_addresses
                .as_ref()
                .split(',')
                .map(|s| s.trim().trim_end_matches('/').to_string())
                .filter(|s| !s.is_empty())
                .collect(),
            app_name: app_name.into(),
            access_token: access_token.into(),
            admin_timeout: Duration::from_secs(3),
            ip: None,
            port: 9999,
            bind: None,
            address: None,
            log_path: PathBuf::from("/data/applogs/xxl-job/jobhandler"),
            log_retention_days: 30,
            shutdown_timeout: Duration::from_secs(10),
        }
    }

    /// Timeout of each call to the admin (`xxl.job.admin.timeout`, default 3 seconds).
    pub fn admin_timeout(mut self, timeout: Duration) -> Self {
        self.admin_timeout = timeout;
        self
    }

    /// IP registered to the admin (`xxl.job.executor.ip`). Default: the local address used to reach the first admin.
    /// In Kubernetes pass the Pod IP (`status.podIP`).
    pub fn ip(mut self, ip: IpAddr) -> Self {
        self.ip = Some(ip);
        self
    }

    /// Port of the embedded HTTP server the admin calls (`xxl.job.executor.port`, default 9999).
    pub fn port(mut self, port: u16) -> Self {
        self.port = port;
        self
    }

    /// Socket address the embedded server listens on. Default `0.0.0.0:<port>`.
    pub fn bind(mut self, bind: SocketAddr) -> Self {
        self.bind = Some(bind);
        self
    }

    /// Full address registered to the admin, e.g. `http://my-executor:9999/` (`xxl.job.executor.address`).
    /// Overrides `ip` and `port` for registration only.
    pub fn address(mut self, address: impl Into<String>) -> Self {
        self.address = Some(address.into());
        self
    }

    /// Directory of the per-run log files the admin shows (`xxl.job.executor.logpath`).
    pub fn log_path(mut self, path: impl Into<PathBuf>) -> Self {
        self.log_path = path.into();
        self
    }

    /// Days to keep per-run log files (`xxl.job.executor.logretentiondays`, default 30; below 3 means never clean).
    pub fn log_retention_days(mut self, days: u32) -> Self {
        self.log_retention_days = days;
        self
    }

    /// How long shutdown waits for running jobs before killing them (default 10 seconds).
    pub fn shutdown_timeout(mut self, timeout: Duration) -> Self {
        self.shutdown_timeout = timeout;
        self
    }

    pub(crate) fn validate(&self) -> Result<(), Error> {
        if self.admin_addresses.is_empty() {
            return Err(Error::Config("admin addresses empty".into()));
        }
        if self.app_name.trim().is_empty() {
            return Err(Error::Config("app name empty".into()));
        }
        if self.access_token.trim().is_empty() {
            return Err(Error::Config(
                "access token empty (xxl-job 3.x requires one per executor group)".into(),
            ));
        }
        if self.admin_timeout.is_zero() {
            return Err(Error::Config("admin timeout must be positive".into()));
        }
        Ok(())
    }

    pub(crate) fn bind_addr(&self) -> SocketAddr {
        self.bind
            .unwrap_or_else(|| SocketAddr::from(([0, 0, 0, 0], self.port)))
    }

    /// The address registered to the admin. `port` is the real listening port (matters when port 0 was asked for).
    pub(crate) fn registry_address(&self, port: u16) -> String {
        if let Some(a) = &self.address {
            if !a.trim().is_empty() {
                return a.trim().to_string();
            }
        }
        let ip = self
            .ip
            .unwrap_or_else(|| local_ip(self.admin_addresses.first().map(String::as_str)));
        match ip {
            IpAddr::V4(v4) => format!("http://{v4}:{port}/"),
            IpAddr::V6(v6) => format!("http://[{v6}]:{port}/"),
        }
    }
}

/// The local IP the OS would use to reach the admin (UDP connect sends nothing). Falls back to 127.0.0.1.
fn local_ip(admin: Option<&str>) -> IpAddr {
    let target = admin
        .and_then(|a| a.split("://").nth(1))
        .and_then(|rest| rest.split('/').next())
        .map(|hostport| {
            if hostport.contains(':') {
                hostport.to_string()
            } else {
                format!("{hostport}:80")
            }
        });
    let probe = |t: &str| -> Option<IpAddr> {
        let s = UdpSocket::bind("0.0.0.0:0").ok()?;
        s.connect(t).ok()?;
        let ip = s.local_addr().ok()?.ip();
        (!ip.is_unspecified()).then_some(ip)
    };
    target
        .as_deref()
        .and_then(probe)
        .or_else(|| probe("8.8.8.8:80"))
        .unwrap_or(IpAddr::from([127, 0, 0, 1]))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn splits_admin_addresses() {
        let c = ExecutorConfig::new(" http://a:8080/ , http://b:8080,", "app", "t");
        assert_eq!(c.admin_addresses, vec!["http://a:8080", "http://b:8080"]);
    }

    #[test]
    fn registry_address() {
        let c = ExecutorConfig::new("http://a:8080", "app", "t")
            .ip("10.0.0.5".parse().unwrap())
            .port(8887);
        assert_eq!(c.registry_address(8887), "http://10.0.0.5:8887/");
        let c = c.address("http://job.svc:8887/");
        assert_eq!(c.registry_address(8887), "http://job.svc:8887/");
    }

    #[test]
    fn rejects_empty_token() {
        assert!(
            ExecutorConfig::new("http://a", "app", " ")
                .validate()
                .is_err()
        );
        assert!(ExecutorConfig::new("", "app", "t").validate().is_err());
        assert!(
            ExecutorConfig::new("http://a", "app", "t")
                .validate()
                .is_ok()
        );
    }
}
