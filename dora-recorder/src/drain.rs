//! Decides when everything sent before a stop request has been received.

use std::{collections::BTreeSet, time::Duration};

/// How long a message sent before the stop request may take to arrive.
const GRACE: Duration = Duration::from_secs(1);
const LIMIT: Duration = Duration::from_secs(5);

/// Tracks each input separately, because one input can be up to date while
/// another still has a backlog.
pub struct Drain {
    /// Inputs that have not delivered a message sent after the stop request.
    pending: BTreeSet<String>,
}

impl Drain {
    pub fn new(inputs: impl Iterator<Item = String>) -> Self {
        Self {
            pending: inputs.collect(),
        }
    }

    /// Shows that `id` has no backlog. Messages can overtake each other
    /// slightly, which the grace period covers.
    pub fn on_message_after_stop(&mut self, id: &str) {
        self.pending.remove(id);
    }

    /// Returns `None` while messages may still follow. Otherwise returns the
    /// inputs that may have been cut off, which is empty unless the limit was hit.
    pub fn finished(&self, since_stop: Duration, queues_empty: bool) -> Option<&BTreeSet<String>> {
        static NONE: BTreeSet<String> = BTreeSet::new();
        if since_stop <= GRACE {
            return None;
        }
        if self.pending.is_empty() || queues_empty {
            return Some(&NONE);
        }
        (since_stop > LIMIT).then_some(&self.pending)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const EARLY: Duration = Duration::from_millis(100);
    const LATE: Duration = Duration::from_millis(1100);

    fn drain() -> Drain {
        Drain::new(["arm".to_string(), "cam".to_string()].into_iter())
    }

    #[test]
    fn finishes_after_the_grace_period_when_every_input_has_passed_the_stop() {
        let mut drain = drain();
        drain.on_message_after_stop("cam");
        assert_eq!(drain.finished(LATE, false), None);
        drain.on_message_after_stop("arm");
        assert_eq!(drain.finished(EARLY, false), None);
        assert_eq!(drain.finished(LATE, false), Some(&BTreeSet::new()));
    }

    #[test]
    fn empty_queues_end_the_wait_only_after_the_grace_period() {
        let drain = drain();
        assert_eq!(drain.finished(EARLY, true), None);
        assert_eq!(drain.finished(LATE, true), Some(&BTreeSet::new()));
    }

    #[test]
    fn a_backlog_left_at_the_limit_is_reported() {
        let mut drain = drain();
        drain.on_message_after_stop("cam");
        assert_eq!(
            drain.finished(LIMIT + EARLY, false),
            Some(&BTreeSet::from(["arm".into()]))
        );
    }
}
