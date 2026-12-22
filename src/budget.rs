use serde::{Deserialize, Serialize};
use std::path::PathBuf;
use std::sync::Mutex;
use tracing::{error, warn};

use crate::durable::replace_file;

const DAY_SECS: u64 = 86_400;

pub const LIMIT_REFUSAL_PREFIX: &str = "Daily VM limit";

/// Caps how long the VM may be billed per UTC day. Time counts from the moment a power-on is
/// accepted until the VM is confirmed stopped. A limit of zero disables the cap.
pub struct DailyBudget {
    limit_secs: Option<u64>,
    state_file: Option<PathBuf>,
    /// The saved usage exists but cannot be read, so nothing is known to be left. The file is
    /// kept as it is; otherwise the next restart would trust it again.
    unreadable: bool,
    inner: Mutex<Inner>,
}

struct Inner {
    day: u64,
    used_secs: u64,
    running_since: Option<u64>,
    settled_at: u64,
}

#[derive(Serialize, Deserialize)]
struct Saved {
    day: u64,
    used_secs: u64,
    running_since: Option<u64>,
    settled_at: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BudgetSnapshot {
    pub limit_secs: Option<u64>,
    pub used_secs: u64,
}

impl BudgetSnapshot {
    pub fn remaining_secs(&self) -> Option<u64> {
        self.limit_secs
            .map(|limit| limit.saturating_sub(self.used_secs))
    }
}

fn hours_minutes(secs: u64) -> String {
    format!("{}h{:02}m", secs / 3600, secs % 3600 / 60)
}

impl DailyBudget {
    #[cfg(test)]
    pub fn disabled() -> Self {
        Self {
            limit_secs: None,
            state_file: None,
            unreadable: false,
            inner: Mutex::new(Inner {
                day: 0,
                used_secs: 0,
                running_since: None,
                settled_at: 0,
            }),
        }
    }

    pub fn new(limit_hours: f64, state_file: Option<PathBuf>, now: u64) -> Self {
        let limit_secs = (limit_hours.is_finite() && limit_hours > 0.0)
            .then(|| (limit_hours * 3600.0).round() as u64);
        let saved = match state_file.as_ref().map(std::fs::read_to_string) {
            None => Ok(None),
            Some(Err(error)) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Some(Err(error)) => Err(error.to_string()),
            Some(Ok(text)) => serde_json::from_str::<Saved>(&text)
                .map(Some)
                .map_err(|error| error.to_string()),
        };
        let unreadable = limit_secs.is_some() && saved.is_err();
        if let (Err(error), Some(path)) = (&saved, &state_file) {
            error!(path = %path.display(), %error, "The saved daily usage cannot be read");
        }
        let inner = match saved.ok().flatten() {
            Some(saved) => Inner {
                day: saved.day,
                used_secs: saved.used_secs,
                running_since: saved.running_since,
                settled_at: saved.settled_at,
            },
            None => Inner {
                day: now / DAY_SECS,
                used_secs: 0,
                running_since: None,
                settled_at: now,
            },
        };
        Self {
            limit_secs,
            state_file,
            unreadable,
            inner: Mutex::new(inner),
        }
    }

    /// A run recorded by the previous process is still billing if the VM is still on, so it keeps
    /// counting from its recorded start. If the VM is off, the run is closed at the last time the
    /// previous process confirmed it was on.
    pub fn reconcile_startup(&self, vm_may_be_running: bool) {
        let mut inner = self.lock();
        if vm_may_be_running {
            return;
        }
        if let Some(since) = inner.running_since {
            let closed_at = inner.settled_at.max(since);
            Self::settle(&mut inner, closed_at);
            inner.running_since = None;
            self.persist(&inner);
        }
    }

    #[cfg(test)]
    pub fn with_used(limit_hours: f64, used_secs: u64, now: u64) -> Self {
        let budget = Self::new(limit_hours, None, now);
        budget.lock().used_secs = used_secs;
        budget
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn settle(inner: &mut Inner, now: u64) {
        let today = now / DAY_SECS;
        if inner.day != today {
            inner.day = today;
            inner.used_secs = 0;
            if let Some(since) = inner.running_since {
                inner.running_since = Some(since.max(today * DAY_SECS));
            }
        }
        if let Some(since) = inner.running_since {
            inner.used_secs += now.saturating_sub(since);
            inner.running_since = Some(now.max(since));
        }
        inner.settled_at = inner.settled_at.max(now);
    }

    pub fn begin_run(&self, now: u64) {
        let mut inner = self.lock();
        Self::settle(&mut inner, now);
        if inner.running_since.is_none() {
            inner.running_since = Some(now);
            self.persist(&inner);
        }
    }

    /// Starts counting before a start is sent and fails unless enough time is left and the
    /// reservation is saved.
    pub fn reserve(&self, now: u64, needed_secs: u64) -> Result<(), String> {
        if let Some(message) = self.refusal(now) {
            return Err(message);
        }
        let mut inner = self.lock();
        Self::settle(&mut inner, now);
        let left = self
            .limit_secs
            .map(|limit| limit.saturating_sub(inner.used_secs));
        if left.is_some_and(|left| left < needed_secs) {
            return Err(format!(
                "{LIMIT_REFUSAL_PREFIX} leaves too little time for a start today."
            ));
        }
        inner.running_since.get_or_insert(now);
        if self.persist(&inner) {
            Ok(())
        } else {
            inner.running_since = None;
            Err(format!("{LIMIT_REFUSAL_PREFIX} usage cannot be saved."))
        }
    }

    pub fn end_run(&self, now: u64) {
        let mut inner = self.lock();
        Self::settle(&mut inner, now);
        if inner.running_since.take().is_some() {
            self.persist(&inner);
        }
    }

    pub fn checkpoint(&self, now: u64) {
        let mut inner = self.lock();
        Self::settle(&mut inner, now);
        if inner.running_since.is_some() {
            self.persist(&inner);
        }
    }

    pub fn snapshot(&self, now: u64) -> BudgetSnapshot {
        let mut inner = self.lock();
        Self::settle(&mut inner, now);
        BudgetSnapshot {
            limit_secs: self.limit_secs,
            used_secs: inner.used_secs,
        }
    }

    pub fn exhausted(&self, now: u64) -> bool {
        self.snapshot(now).remaining_secs() == Some(0)
    }

    pub fn refusal(&self, now: u64) -> Option<String> {
        let snapshot = self.snapshot(now);
        let limit = snapshot.limit_secs?;
        if self.unreadable {
            return Some(format!(
                "{LIMIT_REFUSAL_PREFIX} usage cannot be read. Repair or remove its file and restart the proxy."
            ));
        }
        if snapshot.used_secs < limit {
            return None;
        }
        let resets_in = DAY_SECS - now % DAY_SECS;
        Some(format!(
            "{LIMIT_REFUSAL_PREFIX} of {} reached. The VM stays off until 00:00 UTC (in {}).",
            hours_minutes(limit),
            hours_minutes(resets_in)
        ))
    }

    fn persist(&self, inner: &Inner) -> bool {
        if self.unreadable {
            return false;
        }
        let Some(path) = &self.state_file else {
            return true;
        };
        let saved = Saved {
            day: inner.day,
            used_secs: inner.used_secs,
            running_since: inner.running_since,
            settled_at: inner.settled_at,
        };
        let written = serde_json::to_vec(&saved)
            .map_err(std::io::Error::other)
            .and_then(|bytes| replace_file(path, &bytes));
        if let Err(error) = &written {
            warn!(path = %path.display(), %error, "Could not persist daily usage");
        }
        written.is_ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const DAY0: u64 = 20_000 * DAY_SECS;

    #[test]
    fn counts_only_time_between_begin_and_end() {
        let budget = DailyBudget::new(2.0, None, DAY0);
        budget.begin_run(DAY0 + 100);
        budget.end_run(DAY0 + 1_900);
        assert_eq!(budget.snapshot(DAY0 + 5_000).used_secs, 1_800);
    }

    #[test]
    fn refuses_once_the_limit_is_reached_and_not_before() {
        let budget = DailyBudget::new(2.0, None, DAY0);
        budget.begin_run(DAY0);
        assert!(budget.refusal(DAY0 + 7_199).is_none());
        assert!(!budget.exhausted(DAY0 + 7_199));
        assert!(budget.exhausted(DAY0 + 7_200));
        let message = budget.refusal(DAY0 + 7_200).unwrap();
        assert!(message.contains("2h00m"), "{message}");
        assert!(message.contains("00:00 UTC"), "{message}");
    }

    #[test]
    fn running_across_midnight_charges_only_the_new_day_portion() {
        let budget = DailyBudget::new(2.0, None, DAY0 + DAY_SECS - 3_600);
        budget.begin_run(DAY0 + DAY_SECS - 3_600);
        let snapshot = budget.snapshot(DAY0 + DAY_SECS + 600);
        assert_eq!(snapshot.used_secs, 600);
    }

    #[test]
    fn a_new_day_starts_with_a_fresh_allowance() {
        let budget = DailyBudget::new(1.0, None, DAY0);
        budget.begin_run(DAY0);
        budget.end_run(DAY0 + 3_600);
        assert!(budget.exhausted(DAY0 + 3_601));
        assert!(!budget.exhausted(DAY0 + DAY_SECS));
    }

    #[test]
    fn begin_run_is_idempotent_while_running() {
        let budget = DailyBudget::new(2.0, None, DAY0);
        budget.begin_run(DAY0);
        budget.begin_run(DAY0 + 600);
        assert_eq!(budget.snapshot(DAY0 + 900).used_secs, 900);
    }

    #[test]
    fn zero_or_invalid_limit_disables_the_cap() {
        for hours in [0.0, -1.0, f64::NAN] {
            let budget = DailyBudget::new(hours, None, DAY0);
            budget.begin_run(DAY0);
            assert!(budget.refusal(DAY0 + 10 * 3_600).is_none());
            assert_eq!(budget.snapshot(DAY0).limit_secs, None);
        }
    }

    #[test]
    fn usage_survives_a_restart_on_the_same_day_only() {
        let dir = std::env::temp_dir().join(format!("sl-budget-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join("usage.json");

        let first = DailyBudget::new(2.0, Some(file.clone()), DAY0);
        first.begin_run(DAY0);
        first.end_run(DAY0 + 5_000);

        let same_day = DailyBudget::new(2.0, Some(file.clone()), DAY0 + 6_000);
        assert_eq!(same_day.snapshot(DAY0 + 6_000).used_secs, 5_000);

        let next_day = DailyBudget::new(2.0, Some(file), DAY0 + DAY_SECS);
        assert_eq!(next_day.snapshot(DAY0 + DAY_SECS).used_secs, 0);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn an_unreadable_state_file_refuses_starts_across_restarts_until_it_is_removed() {
        let (dir, file) = temp_state("bad");
        for content in ["", "not json", r#"{"day": 20000}"#] {
            std::fs::write(&file, content).unwrap();
            for _ in 0..2 {
                let budget = DailyBudget::new(2.0, Some(file.clone()), DAY0);
                assert!(budget.refusal(DAY0).unwrap().contains("cannot be read"));
                assert!(budget.reserve(DAY0, 0).is_err());
                budget.begin_run(DAY0);
                budget.checkpoint(DAY0 + 60);
                budget.end_run(DAY0 + 90);
            }
            assert_eq!(std::fs::read_to_string(&file).unwrap(), content);
            let unlimited = DailyBudget::new(0.0, Some(file.clone()), DAY0);
            assert!(unlimited.reserve(DAY0, 600).is_ok());
        }
        std::fs::remove_file(&file).unwrap();
        let budget = DailyBudget::new(2.0, Some(file), DAY0);
        assert!(budget.refusal(DAY0).is_none());
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn a_reservation_needs_enough_time_and_is_saved_before_the_start() {
        let (dir, file) = temp_state("reserve");
        let budget = DailyBudget::new(1.0, Some(file.clone()), DAY0);
        budget.begin_run(DAY0);
        budget.end_run(DAY0 + 3_000);
        assert!(budget.reserve(DAY0 + 3_000, 601).is_err());
        budget.reserve(DAY0 + 3_000, 600).unwrap();

        let restarted = DailyBudget::new(1.0, Some(file), DAY0 + 3_300);
        restarted.reconcile_startup(true);
        assert_eq!(restarted.snapshot(DAY0 + 3_300).used_secs, 3_300);
        std::fs::remove_dir_all(&dir).unwrap();

        let unsaved = DailyBudget::new(1.0, Some(dir.join("usage.json")), DAY0);
        assert!(unsaved.reserve(DAY0, 0).is_err());
        assert_eq!(unsaved.snapshot(DAY0 + 600).used_secs, 0);
    }

    fn temp_state(name: &str) -> (std::path::PathBuf, std::path::PathBuf) {
        let dir = std::env::temp_dir().join(format!("sl-budget-{name}-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join("usage.json");
        (dir, file)
    }

    #[test]
    fn vm_left_on_during_proxy_downtime_keeps_billing_across_midnight() {
        let (dir, file) = temp_state("midnight");
        let power_on = DAY0 + DAY_SECS - 3_600;
        let first = DailyBudget::new(2.0, Some(file.clone()), power_on);
        first.begin_run(power_on);
        first.checkpoint(power_on + 600);
        drop(first);

        let restart = DAY0 + DAY_SECS + 900;
        let second = DailyBudget::new(2.0, Some(file), restart);
        second.reconcile_startup(true);
        assert_eq!(second.snapshot(restart).used_secs, 900);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn vm_left_on_during_proxy_downtime_counts_the_whole_gap_on_the_same_day() {
        let (dir, file) = temp_state("sameday");
        let first = DailyBudget::new(2.0, Some(file.clone()), DAY0);
        first.begin_run(DAY0);
        first.checkpoint(DAY0 + 60);
        drop(first);

        let second = DailyBudget::new(2.0, Some(file), DAY0 + 6_000);
        second.reconcile_startup(true);
        assert_eq!(second.snapshot(DAY0 + 6_000).used_secs, 6_000);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn vm_found_stopped_at_startup_closes_the_run_at_its_last_checkpoint() {
        let (dir, file) = temp_state("stopped");
        let first = DailyBudget::new(2.0, Some(file.clone()), DAY0);
        first.begin_run(DAY0);
        first.checkpoint(DAY0 + 1_000);
        drop(first);

        let second = DailyBudget::new(2.0, Some(file), DAY0 + 9_000);
        second.reconcile_startup(false);
        assert_eq!(second.snapshot(DAY0 + 9_000).used_secs, 1_000);
        std::fs::remove_dir_all(dir).unwrap();
    }
}
