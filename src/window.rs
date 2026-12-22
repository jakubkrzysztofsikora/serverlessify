use serde::{Deserialize, Serialize};
use std::fs::File;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tracing::error;

use crate::cloud::CloudError;
use crate::durable::{directory, replace_file, sync_directory, with_suffix};

pub const ACTIVATION_USED_MESSAGE: &str = "This activation was already used; configure a new one";
pub const WINDOW_CLOSED_MESSAGE: &str = "This activation window is closed";
pub const WINDOW_UNREADABLE_MESSAGE: &str = "The activation window record cannot be used";
pub const START_UNRESOLVED_MESSAGE: &str = "The start of this activation is unresolved";

const LONGEST_WINDOW_SECS: u64 = 86_400;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Start {
    Unsent,
    /// Saved before sending. Without the provider's answer it may or may not have arrived.
    Pending,
    Accepted,
}

/// Permission for one VM activation. `operation_id` names the start at the provider, so another
/// process can look it up when the reply was lost. `cutoff` is in Unix seconds.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Record {
    pub window: String,
    pub vm: String,
    pub operation_id: String,
    pub cutoff: u64,
    pub start: Start,
    pub provider_ref: Option<String>,
    pub revoked: bool,
    /// When the provider reported the start finished and the VM released.
    pub stopped_at: Option<u64>,
}

impl Record {
    fn finished(&self, now: u64) -> bool {
        let closed = self.revoked || now >= self.cutoff;
        self.stopped_at.is_some() || (closed && self.start == Start::Unsent)
    }
}

pub fn now_epoch() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

pub fn load(path: &Path) -> Result<Record, String> {
    let text = std::fs::read_to_string(path)
        .map_err(|error| format!("cannot read {}: {error}", path.display()))?;
    serde_json::from_str(&text)
        .map_err(|error| format!("{} is not a window record: {error}", path.display()))
}

fn save(path: &Path, record: &Record) -> Result<(), String> {
    serde_json::to_vec_pretty(record)
        .map_err(std::io::Error::other)
        .and_then(|bytes| replace_file(path, &bytes))
        .map_err(|error| format!("cannot save {}: {error}", path.display()))
}

/// The lock is a separate file because saving replaces the record file. Dropping it unlocks.
fn lock(path: &Path) -> Result<File, String> {
    let path = with_suffix(path, ".lock");
    File::options()
        .create(true)
        .truncate(false)
        .write(true)
        .open(&path)
        .and_then(|file| file.lock().map(|()| file))
        .map_err(|error| format!("cannot lock {}: {error}", path.display()))
}

fn archived(path: &Path) -> Result<Vec<Record>, String> {
    let failed = |error| format!("cannot list the windows of {}: {error}", path.display());
    let prefix = format!(
        "{}.",
        path.file_name().unwrap_or_default().to_string_lossy()
    );
    let mut records = Vec::new();
    for entry in std::fs::read_dir(directory(path)).map_err(failed)? {
        let entry = entry.map_err(failed)?.path();
        let name = entry.file_name().unwrap_or_default().to_string_lossy();
        if name.starts_with(&prefix) && name.ends_with(".closed") {
            records.push(load(&entry)?);
        }
    }
    Ok(records)
}

/// Opens a new window and archives the previous one next to it. Every earlier window must be
/// finished: released, or closed without a start. Names never return, because an earlier proxy
/// may still run and would stop a VM it takes for its own.
pub fn open(
    path: &Path,
    window: &str,
    vm: &str,
    operation_id: &str,
    cutoff: u64,
) -> Result<Record, String> {
    let named = |id: &str| {
        !id.is_empty()
            && id
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || "-_.".contains(c))
    };
    if !named(window) || !named(operation_id) || vm.trim().is_empty() {
        return Err("the window, VM or operation name is not valid".into());
    }
    let _lock = lock(path)?;
    let now = now_epoch();
    if cutoff <= now || cutoff - now > LONGEST_WINDOW_SECS {
        return Err("the cutoff must be Unix seconds within the next 24 hours".into());
    }
    let previous = path.exists().then(|| load(path)).transpose()?;
    let mut earlier = archived(path)?;
    earlier.extend(previous.clone());
    if earlier.iter().any(|earlier| {
        earlier.window.eq_ignore_ascii_case(window)
            || earlier.operation_id.eq_ignore_ascii_case(operation_id)
            || earlier.vm.eq_ignore_ascii_case(vm)
    }) {
        return Err("the window, operation or VM name was used before".into());
    }
    if let Some(unfinished) = earlier.iter().find(|earlier| !earlier.finished(now)) {
        return Err(format!(
            "window {} is not finished; its start or VM is not settled",
            unfinished.window
        ));
    }
    if let Some(previous) = previous {
        let archive = with_suffix(path, &format!(".{}.closed", previous.window));
        std::fs::rename(path, archive)
            .and_then(|()| sync_directory(path))
            .map_err(|error| format!("cannot archive {}: {error}", path.display()))?;
    }
    let record = Record {
        window: window.to_owned(),
        vm: vm.to_owned(),
        operation_id: operation_id.to_owned(),
        cutoff,
        start: Start::Unsent,
        provider_ref: None,
        revoked: false,
        stopped_at: None,
    };
    save(path, &record)?;
    Ok(record)
}

/// Waits for a start that is being sent right now, so every later start is refused.
pub fn revoke(path: &Path, window: &str) -> Result<Record, String> {
    let _lock = lock(path)?;
    let mut record = load(path)?;
    if record.window != window {
        return Err(format!("the open window is {}", record.window));
    }
    record.revoked = true;
    save(path, &record)?;
    Ok(record)
}

/// A proxy's view of its window. Every decision reads the file again and every change happens
/// under the lock, so an outdated process can neither reopen a window nor move its cutoff.
pub struct Window {
    pub path: PathBuf,
    /// The only window this worker may use
    pub window: String,
    pub vm: String,
    pub operation_id: String,
    /// A start is refused when less time than this is left.
    pub start_secs: u64,
}

impl Window {
    pub fn record(&self) -> Result<Record, &'static str> {
        let record = load(&self.path).map_err(|error| {
            error!(%error, "The activation window cannot be read");
            WINDOW_UNREADABLE_MESSAGE
        })?;
        if record.window != self.window
            || !record.vm.eq_ignore_ascii_case(&self.vm)
            || record.operation_id != self.operation_id
        {
            error!(window = %record.window, "The open activation window belongs to another start");
            return Err(WINDOW_UNREADABLE_MESSAGE);
        }
        Ok(record)
    }

    pub fn admit(&self) -> Result<Record, &'static str> {
        let record = self.record()?;
        if record.stopped_at.is_some() {
            return Err(ACTIVATION_USED_MESSAGE);
        }
        let needed = match record.start {
            Start::Unsent => self.start_secs,
            _ => 0,
        };
        if record.revoked || now_epoch().saturating_add(needed) >= record.cutoff {
            return Err(WINDOW_CLOSED_MESSAGE);
        }
        Ok(record)
    }

    /// Closed before anything was sent. Nothing can be sent later either, so the provider has
    /// nothing to report about it.
    pub fn never_started(&self) -> bool {
        self.record()
            .is_ok_and(|record| record.start == Start::Unsent && record.finished(now_epoch()))
    }

    pub fn time_left(&self) -> Duration {
        let cutoff = self.record().map_or(0, |record| record.cutoff);
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default();
        Duration::from_secs(cutoff).saturating_sub(now)
    }

    /// Past the cutoff the VM stops at once. A window closed for another reason first lets
    /// accepted requests finish.
    pub fn must_stop(&self, busy: bool) -> bool {
        match self.record() {
            Ok(record) if now_epoch() >= record.cutoff => true,
            Ok(record) => !busy && (record.revoked || record.stopped_at.is_some()),
            Err(_) => !busy,
        }
    }

    async fn lock(&self) -> Result<File, CloudError> {
        let path = self.path.clone();
        let locked = tokio::task::spawn_blocking(move || lock(&path)).await;
        locked
            .unwrap_or_else(|error| Err(error.to_string()))
            .map_err(|error| {
                error!(%error, "The activation window cannot be locked");
                CloudError::Window(WINDOW_UNREADABLE_MESSAGE)
            })
    }

    fn update(&self, record: &Record) -> Result<(), CloudError> {
        save(&self.path, record).map_err(|error| {
            error!(%error, "The activation window cannot be saved");
            CloudError::Window(WINDOW_UNREADABLE_MESSAGE)
        })
    }

    /// Sends the one start of this window. `send` returns the provider's own reference.
    /// Holding the lock until the provider answers makes a revocation wait for the outcome.
    pub async fn dispatch<F>(&self, send: impl FnOnce() -> F) -> Result<(), CloudError>
    where
        F: Future<Output = Result<Option<String>, CloudError>>,
    {
        let _lock = self.lock().await?;
        let mut record = self.admit().map_err(CloudError::Window)?;
        if record.start != Start::Unsent {
            return Err(CloudError::ActivationUsed);
        }
        record.start = Start::Pending;
        self.update(&record)?;
        let sent = send().await;
        match &sent {
            Ok(reference) => {
                record.start = Start::Accepted;
                record.provider_ref.clone_from(reference);
            }
            Err(error) if error.is_rejection() => record.start = Start::Unsent,
            Err(_) => return sent.map(|_| ()),
        }
        // The outcome is already real. If it cannot be saved, the start stays pending and is
        // looked up again.
        let _ = self.update(&record);
        sent.map(|_| ())
    }

    /// Records what the provider showed: that it knows the start and, once the start is over and
    /// the VM is released, that this window is finished.
    pub async fn observed(&self, released: bool) {
        let current = |record: &Record| {
            record.start == Start::Accepted && (record.stopped_at.is_some() || !released)
        };
        if self.record().map_or(true, |record| current(&record)) {
            return;
        }
        let Ok(_lock) = self.lock().await else { return };
        let Ok(mut record) = self.record() else {
            return;
        };
        record.start = Start::Accepted;
        if released {
            record.stopped_at.get_or_insert_with(now_epoch);
        }
        let _ = self.update(&record);
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    pub fn temp_file() -> PathBuf {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let id = NEXT.fetch_add(1, Ordering::SeqCst);
        let dir = std::env::temp_dir().join(format!("sl-window-{}-{id}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir.join("window.json")
    }

    fn view(path: &Path) -> Window {
        Window {
            path: path.to_owned(),
            window: "w1".to_owned(),
            vm: "/vm-a".to_owned(),
            operation_id: "dep-a".to_owned(),
            start_secs: 60,
        }
    }

    fn opened(cutoff_in: u64) -> (PathBuf, Window) {
        let path = temp_file();
        open(&path, "w1", "/vm-a", "dep-a", now_epoch() + cutoff_in).unwrap();
        let window = view(&path);
        (path, window)
    }

    pub fn edit(path: &Path, change: impl FnOnce(&mut Record)) {
        let mut record = load(path).unwrap();
        change(&mut record);
        save(path, &record).unwrap();
    }

    fn api(status: u16) -> CloudError {
        let body = String::new();
        CloudError::Api { status, body }
    }

    #[test]
    fn a_new_window_needs_new_names_and_a_finished_predecessor() {
        let (path, _) = opened(600);
        let cutoff = now_epoch() + 600;
        let next = |window: &str| open(&path, window, "/vm-b", "dep-b", cutoff);
        let blocked: [fn(&mut Record); 4] = [
            |_| {},
            |record| record.start = Start::Pending,
            |record| (record.start, record.cutoff) = (Start::Pending, 1),
            |record| (record.start, record.revoked) = (Start::Accepted, true),
        ];
        for change in blocked {
            edit(&path, change);
            let before = load(&path).unwrap();
            assert!(next("w2").unwrap_err().contains("not finished"));
            assert_eq!(load(&path).unwrap(), before);
        }
        edit(&path, |record| record.stopped_at = Some(1));
        for (window, vm, operation) in [
            ("w1", "/vm-b", "dep-b"),
            ("w2", "/VM-A", "dep-b"),
            ("w2", "/vm-b", "dep-a"),
            ("../w2", "/vm-b", "dep-b"),
        ] {
            assert!(open(&path, window, vm, operation, cutoff).is_err());
        }
        for cutoff in [now_epoch(), now_epoch() + 90_000] {
            assert!(open(&path, "w2", "/vm-b", "dep-b", cutoff).is_err());
        }
        next("w2").unwrap();
        assert_eq!(
            load(&with_suffix(&path, ".w1.closed")).unwrap().stopped_at,
            Some(1)
        );

        revoke(&path, "w2").unwrap();
        for (window, vm, operation) in [
            ("W1", "/vm-c", "dep-c"),
            ("w3", "/VM-A", "dep-c"),
            ("w3", "/vm-c", "Dep-A"),
        ] {
            let error = open(&path, window, vm, operation, cutoff).unwrap_err();
            assert!(error.contains("used before"), "{error}");
        }
        open(&path, "w3", "/vm-c", "dep-c", cutoff).unwrap();
        revoke(&path, "w3").unwrap();
        let damaged = with_suffix(&path, ".w1.closed");
        let intact = std::fs::read(&damaged).unwrap();
        std::fs::write(&damaged, "{").unwrap();
        assert!(open(&path, "w4", "/vm-d", "dep-d", cutoff).is_err());
        std::fs::write(&damaged, intact).unwrap();
        open(&path, "w4", "/vm-d", "dep-d", cutoff).unwrap();
        std::fs::write(&path, "{").unwrap();
        assert!(open(&path, "w5", "/vm-e", "dep-e", cutoff).is_err());
    }

    #[test]
    fn moving_an_unsettled_window_aside_does_not_allow_a_new_one() {
        for start in [Start::Pending, Start::Accepted] {
            let (path, _) = opened(600);
            edit(&path, |record| {
                (record.start, record.revoked, record.cutoff) = (start, true, 1);
            });
            let aside = with_suffix(&path, ".w1.closed");
            std::fs::rename(&path, &aside).unwrap();
            let next = || open(&path, "w2", "/vm-b", "dep-b", now_epoch() + 600);
            assert!(next().unwrap_err().contains("w1 is not finished"));
            assert!(!path.exists());
            edit(&aside, |record| record.stopped_at = Some(1));
            next().unwrap();
        }
    }

    #[tokio::test]
    async fn a_window_that_does_not_permit_a_start_sends_nothing() {
        let sends = AtomicUsize::new(0);
        let refused: [fn(&mut Record); 7] = [
            |record| record.revoked = true,
            |record| record.cutoff = now_epoch() + 60,
            |record| record.start = Start::Pending,
            |record| record.start = Start::Accepted,
            |record| record.stopped_at = Some(1),
            |record| record.vm = "/vm-b".to_owned(),
            |record| record.operation_id = "dep-b".to_owned(),
        ];
        let send = || async {
            sends.fetch_add(1, Ordering::SeqCst);
            Ok(None)
        };
        for change in refused {
            let (path, window) = opened(600);
            edit(&path, change);
            let before = load(&path).unwrap();
            assert!(window.dispatch(send).await.is_err());
            assert_eq!(load(&path).unwrap(), before);
        }
        let (path, window) = opened(600);
        std::fs::write(&path, "{\"window\": \"w1\"").unwrap();
        assert!(window.dispatch(send).await.is_err());
        std::fs::remove_file(&path).unwrap();
        assert!(window.dispatch(send).await.is_err());
        assert_eq!(sends.load(Ordering::SeqCst), 0);

        let (_, window) = opened(600);
        window.dispatch(send).await.unwrap();
        assert_eq!(sends.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn a_worker_from_another_window_with_the_same_names_changes_nothing() {
        let (path, stale) = opened(600);
        assert!(stale.admit().is_ok());
        edit(&path, |record| record.window = "w3".to_owned());
        let later = load(&path).unwrap();

        let sends = AtomicUsize::new(0);
        let send = || async {
            sends.fetch_add(1, Ordering::SeqCst);
            Ok(None)
        };
        assert!(stale.dispatch(send).await.is_err());
        stale.observed(true).await;
        assert!(stale.admit().is_err() && stale.time_left().is_zero());
        assert_eq!(sends.load(Ordering::SeqCst), 0);
        assert_eq!(load(&path).unwrap(), later);

        let mut current = view(&path);
        current.window = "w3".to_owned();
        current.dispatch(send).await.unwrap();
        assert_eq!(sends.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn the_start_is_saved_before_sending_and_its_outcome_after() {
        for (reply, start, reference) in [
            (Ok(Some("ref-1".to_owned())), Start::Accepted, Some("ref-1")),
            (Err(api(400)), Start::Unsent, None),
            (Err(api(504)), Start::Pending, None),
        ] {
            let (path, window) = opened(600);
            let _ = window
                .dispatch(|| async {
                    assert_eq!(load(&path).unwrap().start, Start::Pending);
                    reply
                })
                .await;
            let record = load(&path).unwrap();
            assert_eq!(record.start, start);
            assert_eq!(record.provider_ref.as_deref(), reference);
        }
    }

    #[tokio::test]
    async fn revoking_waits_for_a_start_in_transit_and_outlives_every_later_writer() {
        let (path, window) = opened(600);
        let cutoff = load(&path).unwrap().cutoff;
        let window = Arc::new(window);
        let (entered, started) = tokio::sync::oneshot::channel();
        let (reply, answer) = tokio::sync::oneshot::channel::<()>();
        let sender = Arc::clone(&window);
        let start = tokio::spawn(async move {
            let send = || async {
                entered.send(()).unwrap();
                answer.await.unwrap();
                Ok(None)
            };
            sender.dispatch(send).await
        });
        started.await.unwrap();
        let revoked = path.clone();
        let revoking = tokio::task::spawn_blocking(move || revoke(&revoked, "w1"));
        tokio::time::sleep(Duration::from_millis(80)).await;
        assert!(!revoking.is_finished());
        reply.send(()).unwrap();
        start.await.unwrap().unwrap();
        let record = revoking.await.unwrap().unwrap();
        assert!(record.revoked && record.start == Start::Accepted);

        window.observed(false).await;
        window.observed(true).await;
        let record = load(&path).unwrap();
        assert!(record.revoked && record.stopped_at.is_some());
        assert_eq!(record.cutoff, cutoff);
        assert!(revoke(&path, "w2").is_err());
    }

    #[tokio::test]
    async fn a_process_that_dies_while_sending_leaves_a_pending_start_and_no_lock() {
        let (path, window) = opened(600);
        let (entered, started) = tokio::sync::oneshot::channel();
        let start = tokio::spawn(async move {
            let send = || async {
                entered.send(()).unwrap();
                std::future::pending().await
            };
            window.dispatch(send).await
        });
        started.await.unwrap();
        start.abort();
        assert!(start.await.unwrap_err().is_cancelled());
        assert_eq!(load(&path).unwrap().start, Start::Pending);

        let restarted = view(&path);
        assert!(matches!(
            restarted.dispatch(|| async { Ok(None) }).await,
            Err(CloudError::ActivationUsed)
        ));
        restarted.observed(true).await;
        assert!(load(&path).unwrap().stopped_at.is_some());
    }
}
