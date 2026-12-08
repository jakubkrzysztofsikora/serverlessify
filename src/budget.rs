use serde::{Deserialize, Serialize};
use std::path::PathBuf;
use std::sync::Mutex;
use tracing::warn;

const DAY_SECS: u64 = 86_400;

pub const LIMIT_REFUSAL_PREFIX: &str = "Daily VM limit";

/// Caps how long the VM may be billed per UTC day. Time counts from the moment a power-on is
/// accepted until the VM is confirmed stopped. A limit of zero disables the cap.
pub struct DailyBudget {
    limit_secs: Option<u64>,
    state_file: Option<PathBuf>,
    inner: Mutex<Inner>,
}

struct Inner {
    day: u64,
    used_secs: u64,
    running_since: Option<u64>,
}

#[derive(Serialize, Deserialize)]
struct Saved {
    day: u64,
    used_secs: u64,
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
            inner: Mutex::new(Inner {
                day: 0,
                used_secs: 0,
                running_since: None,
            }),
        }
    }

    pub fn new(limit_hours: f64, state_file: Option<PathBuf>, now: u64) -> Self {
        let limit_secs = (limit_hours.is_finite() && limit_hours > 0.0)
            .then(|| (limit_hours * 3600.0).round() as u64);
        let today = now / DAY_SECS;
        let used_secs = state_file
            .as_ref()
            .and_then(|path| std::fs::read_to_string(path).ok())
            .and_then(|text| serde_json::from_str::<Saved>(&text).ok())
            .filter(|saved| saved.day == today)
            .map_or(0, |saved| saved.used_secs);
        Self {
            limit_secs,
            state_file,
            inner: Mutex::new(Inner {
                day: today,
                used_secs,
                running_since: None,
            }),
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
    }

    pub fn begin_run(&self, now: u64) {
        let mut inner = self.lock();
        Self::settle(&mut inner, now);
        inner.running_since.get_or_insert(now);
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

    fn persist(&self, inner: &Inner) {
        let Some(path) = &self.state_file else {
            return;
        };
        let saved = Saved {
            day: inner.day,
            used_secs: inner.used_secs,
        };
        let tmp = path.with_extension("tmp");
        let written = serde_json::to_vec(&saved)
            .map_err(std::io::Error::other)
            .and_then(|bytes| std::fs::write(&tmp, bytes))
            .and_then(|()| std::fs::rename(&tmp, path));
        if let Err(error) = written {
            warn!(path = %path.display(), %error, "Could not persist daily usage");
        }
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
    fn corrupt_state_file_starts_from_zero() {
        let dir = std::env::temp_dir().join(format!("sl-budget-bad-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join("usage.json");
        std::fs::write(&file, "not json").unwrap();
        let budget = DailyBudget::new(2.0, Some(file), DAY0);
        assert_eq!(budget.snapshot(DAY0).used_secs, 0);
        std::fs::remove_dir_all(dir).unwrap();
    }
}
