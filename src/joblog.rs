//! Per-run log files, laid out like the Java executor: `<log_path>/<yyyy-MM-dd>/<logId>.log`.
//! The admin reads them through `POST /log` while a run is going on and afterwards.

use std::fs::{self, OpenOptions};
use std::io::{self, BufRead, BufReader, Write};
use std::panic::Location;
use std::path::{Path, PathBuf};

use chrono::{Local, NaiveDate, TimeZone};

use crate::model::LogData;

#[derive(Debug, Clone)]
pub(crate) struct LogStore {
    base: PathBuf,
    callback_dir: PathBuf,
}

impl LogStore {
    pub(crate) fn new(base: &Path) -> io::Result<Self> {
        let callback_dir = base.join("callbacklogs");
        fs::create_dir_all(&callback_dir)?;
        Ok(Self {
            base: base.to_path_buf(),
            callback_dir,
        })
    }

    pub(crate) fn callback_dir(&self) -> &Path {
        &self.callback_dir
    }

    /// `<base>/<yyyy-MM-dd of log_date_time in local time>/<log_id>.log`
    pub(crate) fn file_for(&self, log_date_time_ms: i64, log_id: i64) -> PathBuf {
        let day = Local
            .timestamp_millis_opt(log_date_time_ms)
            .single()
            .unwrap_or_else(Local::now)
            .format("%Y-%m-%d")
            .to_string();
        self.base.join(day).join(format!("{log_id}.log"))
    }

    /// Reads from line `from_line` (1-based) to the end, like `XxlJobFileAppender.readLog`.
    pub(crate) fn read(&self, file: &Path, from_line: i32) -> LogData {
        let f = match fs::File::open(file) {
            Ok(f) => f,
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                return LogData {
                    from_line_num: from_line,
                    to_line_num: 0,
                    log_content: "readLog fail, logFile not exists".into(),
                    is_end: true,
                };
            }
            Err(e) => {
                tracing::warn!(file = %file.display(), error = %e, "xxl-job read log file failed");
                return LogData {
                    from_line_num: from_line,
                    to_line_num: 0,
                    log_content: String::new(),
                    is_end: false,
                };
            }
        };
        let mut content = String::new();
        let mut to_line = 0;
        for (i, line) in BufReader::new(f).lines().enumerate() {
            let n = i as i32 + 1;
            let Ok(line) = line else { break };
            if n < from_line {
                continue;
            }
            to_line = n;
            content.push_str(&line);
            content.push('\n');
        }
        LogData {
            from_line_num: from_line,
            to_line_num: to_line,
            log_content: content,
            is_end: false,
        }
    }

    /// Deletes day directories older than `retention_days` (only when it is at least 3, like the Java executor).
    pub(crate) fn clean(&self, retention_days: u32) {
        if retention_days < 3 {
            return;
        }
        let today = Local::now().date_naive();
        let Ok(entries) = fs::read_dir(&self.base) else {
            return;
        };
        for entry in entries.flatten() {
            let name = entry.file_name();
            let Some(name) = name.to_str() else { continue };
            let Ok(day) = NaiveDate::parse_from_str(name, "%Y-%m-%d") else {
                continue;
            };
            if !entry.path().is_dir() {
                continue;
            }
            if today > day + chrono::Days::new(retention_days as u64) {
                if let Err(e) = fs::remove_dir_all(entry.path()) {
                    tracing::warn!(dir = %entry.path().display(), error = %e, "xxl-job clean log dir failed");
                }
            }
        }
    }
}

/// Appends one line: `yyyy-MM-dd HH:mm:ss [file]-[line]-[thread] message`.
pub(crate) fn append(file: &Path, location: &Location<'_>, thread: &str, message: &str) {
    let line = format!(
        "{} [{}]-[{}]-[{}] {}\n",
        Local::now().format("%Y-%m-%d %H:%M:%S"),
        location.file(),
        location.line(),
        thread,
        message
    );
    let result = file
        .parent()
        .map_or(Ok(()), fs::create_dir_all)
        .and_then(|_| OpenOptions::new().create(true).append(true).open(file))
        .and_then(|mut f| f.write_all(line.as_bytes()));
    if let Err(e) = result {
        tracing::warn!(file = %file.display(), error = %e, "xxl-job write log file failed");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tmp(name: &str) -> PathBuf {
        let p = std::env::temp_dir().join(format!(
            "xxl-job-executor-test-{name}-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&p);
        p
    }

    #[test]
    fn write_and_read_from_line() {
        let base = tmp("log");
        let store = LogStore::new(&base).unwrap();
        let file = store.file_for(Local::now().timestamp_millis(), 42);
        assert!(file.ends_with(format!("{}/42.log", Local::now().format("%Y-%m-%d"))));
        let loc = Location::caller();
        append(&file, loc, "t", "one");
        append(&file, loc, "t", "two\nthree");
        let all = store.read(&file, 1);
        assert_eq!(
            (all.from_line_num, all.to_line_num, all.is_end),
            (1, 3, false)
        );
        assert!(all.log_content.contains("] one\n"));
        let rest = store.read(&file, 3);
        assert_eq!(
            (rest.to_line_num, rest.log_content.as_str()),
            (3, "three\n")
        );
        let none = store.read(&file, 9);
        assert_eq!((none.to_line_num, none.log_content.as_str()), (0, ""));
        let missing = store.read(&base.join("nope.log"), 1);
        assert!(missing.is_end);
        fs::remove_dir_all(base).unwrap();
    }

    #[test]
    fn clean_keeps_recent_days() {
        let base = tmp("clean");
        let store = LogStore::new(&base).unwrap();
        let old = base.join("2000-01-01");
        let recent = base.join(Local::now().format("%Y-%m-%d").to_string());
        fs::create_dir_all(&old).unwrap();
        fs::create_dir_all(&recent).unwrap();
        store.clean(2);
        assert!(old.exists(), "below 3 days means never clean");
        store.clean(3);
        assert!(!old.exists());
        assert!(recent.exists());
        assert!(store.callback_dir().exists());
        fs::remove_dir_all(base).unwrap();
    }
}
