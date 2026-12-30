//! Reports finished runs to the admin in batches. Failed batches go to `<log_path>/callbacklogs/` and are retried
//! every 30 seconds (also after a restart), like the Java executor's `TriggerCallbackThread`.

use std::collections::hash_map::DefaultHasher;
use std::fs;
use std::hash::{Hash, Hasher};
use std::panic::Location;
use std::time::Duration;

use tokio::sync::{mpsc, oneshot};

use crate::admin::AdminClient;
use crate::joblog::{self, LogStore};
use crate::model::CallbackData;

const BATCH: usize = 50;
const THREAD: &str = "xxl-job, executor TriggerCallbackThread";
pub(crate) const RETRY_INTERVAL: Duration = Duration::from_secs(30);

pub(crate) enum Msg {
    Data(CallbackData),
    /// Replies once everything queued before it has been sent (or saved for retry).
    Flush(oneshot::Sender<()>),
}

#[derive(Clone)]
pub(crate) struct CallbackSender(mpsc::UnboundedSender<Msg>);

impl CallbackSender {
    pub(crate) fn push(&self, data: CallbackData) {
        if self.0.send(Msg::Data(data)).is_err() {
            tracing::warn!("xxl-job callback queue closed, result dropped");
        }
    }

    pub(crate) async fn flush(&self) {
        let (tx, rx) = oneshot::channel();
        if self.0.send(Msg::Flush(tx)).is_ok() {
            let _ = rx.await;
        }
    }
}

pub(crate) fn channel() -> (CallbackSender, mpsc::UnboundedReceiver<Msg>) {
    let (tx, rx) = mpsc::unbounded_channel();
    (CallbackSender(tx), rx)
}

pub(crate) async fn run(mut rx: mpsc::UnboundedReceiver<Msg>, admin: AdminClient, logs: LogStore) {
    while let Some(first) = rx.recv().await {
        let mut batch = Vec::new();
        let mut flush = None;
        match first {
            Msg::Data(d) => batch.push(d),
            Msg::Flush(tx) => flush = Some(tx),
        }
        while flush.is_none() && batch.len() < BATCH {
            match rx.try_recv() {
                Ok(Msg::Data(d)) => batch.push(d),
                Ok(Msg::Flush(tx)) => flush = Some(tx),
                Err(_) => break,
            }
        }
        if !batch.is_empty() {
            send(&admin, &logs, batch).await;
        }
        if let Some(tx) = flush {
            let _ = tx.send(());
        }
    }
}

async fn send(admin: &AdminClient, logs: &LogStore, batch: Vec<CallbackData>) {
    match admin.callback(&batch).await {
        Ok(()) => append_all(logs, &batch, "<br>----------- xxl-job job callback finish."),
        Err(e) => {
            tracing::warn!(error = %e, count = batch.len(), "xxl-job callback failed, will retry");
            append_all(
                logs,
                &batch,
                &format!("<br>----------- xxl-job job callback fail, callbackResult:{e}"),
            );
            save(logs, &batch);
        }
    }
}

fn append_all(logs: &LogStore, batch: &[CallbackData], line: &str) {
    for d in batch {
        joblog::append(
            &logs.file_for(d.log_date_time, d.log_id),
            Location::caller(),
            THREAD,
            line,
        );
    }
}

fn save(logs: &LogStore, batch: &[CallbackData]) {
    let Ok(json) = serde_json::to_string(batch) else {
        return;
    };
    let mut h = DefaultHasher::new();
    json.hash(&mut h);
    let file = logs
        .callback_dir()
        .join(format!("xxl-job-callback-{:016x}.log", h.finish()));
    if let Err(e) = fs::create_dir_all(logs.callback_dir()).and_then(|_| fs::write(&file, json)) {
        tracing::error!(file = %file.display(), error = %e, "xxl-job save failed callback");
    }
}

/// Resends saved batches once. Each file is removed before sending; a failure saves it again.
pub(crate) async fn retry_saved(admin: &AdminClient, logs: &LogStore) {
    let Ok(entries) = fs::read_dir(logs.callback_dir()) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if !path.is_file() {
            continue;
        }
        let content = fs::read_to_string(&path);
        if let Err(e) = fs::remove_file(&path) {
            tracing::warn!(file = %path.display(), error = %e, "xxl-job remove callback file failed");
            continue;
        }
        match content.map(|c| serde_json::from_str::<Vec<CallbackData>>(&c)) {
            Ok(Ok(batch)) if !batch.is_empty() => send(admin, logs, batch).await,
            Ok(Ok(_)) => {}
            _ => tracing::warn!(file = %path.display(), "xxl-job dropped unreadable callback file"),
        }
    }
}
