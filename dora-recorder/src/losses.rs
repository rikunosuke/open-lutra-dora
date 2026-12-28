//! What is known to be missing from a recording.

use std::collections::{BTreeMap, BTreeSet};

/// Error texts can contain changing details; further ones are only counted.
const MAX_DISTINCT_ERRORS: usize = 20;
const OTHER_ERRORS: &str = "other errors";

#[derive(Default)]
pub struct Losses {
    /// Messages per topic that arrived faster than they could be processed.
    pub overflowed: BTreeMap<String, u64>,
    /// Messages per topic that could not be stored as Arrow IPC.
    pub unencodable: BTreeMap<String, u64>,
    /// Topics that may still have had messages waiting when stopping took too long.
    pub cut_off: BTreeSet<String>,
    /// Errors reported by dora, with their count.
    pub errors: BTreeMap<String, u64>,
}

impl Losses {
    pub fn is_empty(&self) -> bool {
        self.overflowed.is_empty()
            && self.unencodable.is_empty()
            && self.cut_off.is_empty()
            && self.errors.is_empty()
    }

    /// Returns whether this error is new and should be shown right away.
    pub fn add_error(&mut self, error: &str) -> bool {
        if let Some(count) = self.errors.get_mut(error) {
            *count += 1;
            return false;
        }
        let is_new = self.errors.len() < MAX_DISTINCT_ERRORS;
        let key = if is_new { error } else { OTHER_ERRORS };
        *self.errors.entry(key.into()).or_default() += 1;
        is_new
    }

    pub fn warnings(&self) -> Vec<String> {
        let mut warnings = Vec::new();
        for (topic, count) in &self.overflowed {
            warnings.push(format!(
                "{count} messages of {topic} were discarded because recording fell behind"
            ));
        }
        for (topic, count) in &self.unencodable {
            warnings.push(format!("{count} messages of {topic} could not be encoded"));
        }
        for topic in &self.cut_off {
            warnings.push(format!(
                "the last messages of {topic} may be missing because stopping took too long"
            ));
        }
        for (error, count) in &self.errors {
            warnings.push(format!("dora reported {count}x: {error}"));
        }
        warnings
    }

    /// Entries for the recording's `dora-end` metadata.
    pub fn to_metadata(&self) -> BTreeMap<String, String> {
        let json = |value: serde_json::Value| value.to_string();
        BTreeMap::from([
            (
                "overflowed".into(),
                json(serde_json::json!(self.overflowed)),
            ),
            (
                "unencodable".into(),
                json(serde_json::json!(self.unencodable)),
            ),
            ("cut_off".into(), json(serde_json::json!(self.cut_off))),
            ("errors".into(), json(serde_json::json!(self.errors))),
        ])
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_kind_of_loss_is_reported() {
        assert!(Losses::default().is_empty());
        let mut kinds: [Losses; 4] = Default::default();
        kinds[0].overflowed.insert("a/b".into(), 2);
        kinds[1].unencodable.insert("a/b".into(), 3);
        kinds[2].cut_off.insert("a/b".into());
        kinds[3].add_error("messages on this input are being dropped");
        for losses in kinds {
            assert!(!losses.is_empty());
            assert_eq!(losses.warnings().len(), 1);
            let stored = losses.to_metadata();
            assert_eq!(stored.values().filter(|v| v.len() > 2).count(), 1);
        }
    }

    #[test]
    fn errors_are_shown_once_and_bounded() {
        let mut losses = Losses::default();
        assert!(losses.add_error("x"));
        assert!(!losses.add_error("x"));
        for i in 0..100 {
            losses.add_error(&format!("error {i}"));
        }
        assert_eq!(losses.errors["x"], 2);
        assert_eq!(losses.errors.len(), MAX_DISTINCT_ERRORS + 1);
        assert_eq!(losses.errors.values().sum::<u64>(), 102);
    }
}
