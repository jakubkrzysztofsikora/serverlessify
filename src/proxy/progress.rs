//! Cold-start progress tracking and the human-readable status lines streamed to chat clients while
//! a request waits for the VM. Pure logic, no I/O, so the wording and pacing are unit-testable.

use std::time::{Duration, Instant};

/// How far the current cold start has got, as observed by the proxy.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum ColdStartPhase {
    Idle,
    CheckingVm,
    PoweringOn,
    VmBooting,
    ModelLoading,
    Ready,
    Failed,
}

impl ColdStartPhase {
    pub(super) fn as_str(self) -> &'static str {
        match self {
            Self::Idle => "idle",
            Self::CheckingVm => "checking_vm",
            Self::PoweringOn => "powering_on",
            Self::VmBooting => "vm_booting",
            Self::ModelLoading => "model_loading",
            Self::Ready => "ready",
            Self::Failed => "failed",
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub(super) struct ColdStartProgress {
    pub phase: ColdStartPhase,
    pub began: Option<Instant>,
}

impl Default for ColdStartProgress {
    fn default() -> Self {
        Self {
            phase: ColdStartPhase::Idle,
            began: None,
        }
    }
}

/// Payload-free view of the proxy lifecycle, for status text and the status endpoint.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum LifecycleLabel {
    Running,
    Unready,
    Starting,
    Stopping,
    Uncertain,
    Stopped,
    Spent,
}

impl LifecycleLabel {
    pub(super) fn as_str(self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::Unready => "unready",
            Self::Starting => "starting",
            Self::Stopping => "stopping",
            Self::Uncertain => "uncertain",
            Self::Stopped => "stopped",
            Self::Spent => "activation_used",
        }
    }
}

fn label(lifecycle: LifecycleLabel, phase: ColdStartPhase) -> &'static str {
    match (lifecycle, phase) {
        (LifecycleLabel::Stopping, _) => {
            "the VM is shutting down after idling; waiting for that to finish before powering it back on"
        }
        (LifecycleLabel::Uncertain, _) => "the VM state is uncertain; asking the cloud provider",
        (_, ColdStartPhase::VmBooting) => "the VM is booting",
        (_, ColdStartPhase::ModelLoading) => {
            "the VM is up; the model server is loading the model onto the GPU"
        }
        (_, ColdStartPhase::Ready) => "the model server is ready",
        (_, ColdStartPhase::Failed) => "the cold start failed",
        _ => "powering on the GPU VM",
    }
}

const REMINDER_EVERY: Duration = Duration::from_secs(60);

/// Decides what each status chunk says: a full line when the phase changes, a dot as a heartbeat
/// otherwise, and a short reminder line once a minute so a long wait stays legible.
pub(super) struct StatusTracker {
    last_label: Option<&'static str>,
    last_line_at: Duration,
}

impl StatusTracker {
    pub(super) fn new() -> Self {
        Self {
            last_label: None,
            last_line_at: Duration::ZERO,
        }
    }

    pub(super) fn next_text(
        &mut self,
        lifecycle: LifecycleLabel,
        phase: ColdStartPhase,
        elapsed: Duration,
    ) -> String {
        let current = label(lifecycle, phase);
        let stamp = super::sse::format_elapsed(elapsed);
        match self.last_label {
            None => {
                self.last_label = Some(current);
                self.last_line_at = elapsed;
                format!(
                    "serverlessify: the GPU VM is off, so it is being started for this request. A cold start usually takes several minutes; progress follows.\n[{stamp}] {current}…"
                )
            }
            Some(previous) if previous != current => {
                self.last_label = Some(current);
                self.last_line_at = elapsed;
                format!("\n[{stamp}] {current}…")
            }
            Some(_) if elapsed.saturating_sub(self.last_line_at) >= REMINDER_EVERY => {
                self.last_line_at = elapsed;
                format!("\n[{stamp}] still: {current}…")
            }
            Some(_) => ".".to_owned(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn secs(n: u64) -> Duration {
        Duration::from_secs(n)
    }

    #[test]
    fn first_status_explains_the_cold_start_and_names_the_phase() {
        let mut tracker = StatusTracker::new();
        let text = tracker.next_text(
            LifecycleLabel::Starting,
            ColdStartPhase::PoweringOn,
            secs(0),
        );
        assert!(text.contains("cold start usually takes several minutes"));
        assert!(text.contains("[0:00] powering on the GPU VM"));
    }

    #[test]
    fn same_phase_sends_dots_then_a_reminder_each_minute() {
        let mut tracker = StatusTracker::new();
        tracker.next_text(LifecycleLabel::Starting, ColdStartPhase::VmBooting, secs(0));
        for t in [10, 20, 30, 40, 50] {
            assert_eq!(
                tracker.next_text(LifecycleLabel::Starting, ColdStartPhase::VmBooting, secs(t)),
                "."
            );
        }
        let reminder = tracker.next_text(
            LifecycleLabel::Starting,
            ColdStartPhase::VmBooting,
            secs(60),
        );
        assert_eq!(reminder, "\n[1:00] still: the VM is booting…");
        assert_eq!(
            tracker.next_text(
                LifecycleLabel::Starting,
                ColdStartPhase::VmBooting,
                secs(70)
            ),
            "."
        );
    }

    #[test]
    fn phase_change_starts_a_new_line() {
        let mut tracker = StatusTracker::new();
        tracker.next_text(LifecycleLabel::Starting, ColdStartPhase::VmBooting, secs(0));
        let text = tracker.next_text(
            LifecycleLabel::Starting,
            ColdStartPhase::ModelLoading,
            secs(95),
        );
        assert_eq!(
            text,
            "\n[1:35] the VM is up; the model server is loading the model onto the GPU…"
        );
    }

    #[test]
    fn a_vm_that_is_stopping_is_reported_before_any_cold_start_phase() {
        let mut tracker = StatusTracker::new();
        let text = tracker.next_text(LifecycleLabel::Stopping, ColdStartPhase::Idle, secs(0));
        assert!(text.contains("shutting down after idling"));
    }

    #[test]
    fn phases_and_lifecycles_have_stable_wire_names() {
        assert_eq!(ColdStartPhase::ModelLoading.as_str(), "model_loading");
        assert_eq!(ColdStartPhase::default_for_test().as_str(), "idle");
        assert_eq!(LifecycleLabel::Stopped.as_str(), "stopped");
    }

    impl ColdStartPhase {
        fn default_for_test() -> Self {
            ColdStartProgress::default().phase
        }
    }
}
