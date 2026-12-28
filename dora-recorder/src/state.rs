//! What the recorder service knows, shared between the thread that receives
//! from the robot and the API.

use crate::{metadata, record::Summary, sink};
use dora_message::metadata::Metadata;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Mutex, MutexGuard},
    time::Instant,
};
use tokio::sync::oneshot;

#[derive(Clone, Serialize)]
pub struct ActiveRecording {
    pub id: String,
    /// Unix time in seconds.
    pub started_at: f64,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct FinishedRecording {
    pub id: String,
    pub started_at: f64,
    pub ended_at: f64,
    pub messages: Option<u64>,
    /// What is known to be missing.
    pub warnings: Vec<String>,
    /// Set when the recording could not be saved completely.
    pub error: Option<String>,
}

impl FinishedRecording {
    pub fn new(active: ActiveRecording, ended_at: f64, summary: eyre::Result<Summary>) -> Self {
        let (messages, warnings, error) = match summary {
            Ok(summary) => {
                let mut warnings = summary.losses.warnings();
                let silent = summary.silent.iter();
                warnings.extend(silent.map(|topic| format!("no messages arrived for {topic}")));
                (Some(summary.messages), warnings, None)
            }
            Err(error) => (None, Vec::new(), Some(format!("{error:#}"))),
        };
        Self {
            id: active.id,
            started_at: active.started_at,
            ended_at,
            messages,
            warnings,
            error,
        }
    }
}

#[derive(Default)]
pub struct State {
    /// Topics of the joined dataflow; `None` while not connected.
    pub topics: Option<BTreeSet<String>>,
    pub connection_error: Option<String>,
    pub recording: Option<ActiveRecording>,
    pub last_recording: Option<FinishedRecording>,
    /// Observed topics and the parameter that holds their sensor time.
    pub subscriptions: BTreeMap<String, Option<String>>,
    /// Arrival (in seconds on this service's clock) and sensor time of each
    /// message since the last event.
    arrivals: BTreeMap<String, Vec<(f64, Option<i64>)>>,
    waiters: BTreeMap<String, Vec<oneshot::Sender<Vec<u8>>>>,
}

pub struct Shared {
    state: Mutex<State>,
    started: Instant,
}

impl Shared {
    pub fn new(last_recording: Option<FinishedRecording>) -> Self {
        Self {
            state: Mutex::new(State {
                last_recording,
                ..State::default()
            }),
            started: Instant::now(),
        }
    }

    pub fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().expect("no thread panics with the lock")
    }

    /// Notes the arrival of a message. Returns whether somebody waits for its contents.
    pub fn observe(&self, topic: &str, metadata: &Metadata) -> bool {
        let now = self.started.elapsed().as_secs_f64();
        let mut state = self.lock();
        let Some(stamp) = state.subscriptions.get(topic) else {
            return false;
        };
        let stamp = stamp
            .as_ref()
            .and_then(|name| metadata::stamp_nanos(metadata, name));
        let arrivals = state.arrivals.entry(topic.into()).or_default();
        arrivals.push((now, stamp));
        state.waiters.contains_key(topic)
    }

    /// Hands a message to everybody who waits for it.
    pub fn deliver(&self, topic: &str, log_time: u64, metadata: &Metadata, payload: &[u8]) {
        let waiters = self.lock().waiters.remove(topic).unwrap_or_default();
        match sink::single_message(topic, log_time, metadata, payload) {
            Ok(message) => {
                for waiter in waiters {
                    // A waiter that gave up is no longer listening.
                    let _ = waiter.send(message.clone());
                }
            }
            Err(error) => eprintln!("warning: cannot show a message of {topic}: {error:#}"),
        }
    }

    /// Resolves with the next message of an observed topic.
    pub fn next_message(&self, topic: &str) -> Option<oneshot::Receiver<Vec<u8>>> {
        let mut state = self.lock();
        if !state.subscriptions.contains_key(topic) {
            return None;
        }
        let (sender, receiver) = oneshot::channel();
        let waiters = state.waiters.entry(topic.into()).or_default();
        waiters.retain(|waiter| !waiter.is_closed());
        waiters.push(sender);
        Some(receiver)
    }

    pub fn status(&self) -> Value {
        status(&self.lock())
    }

    /// The status plus everything observed since the previous call.
    pub fn take_event(&self) -> Value {
        let mut state = self.lock();
        let topics = state.topics.iter().flatten();
        let topics: Vec<_> = topics
            .map(|name| json!({ "name": name, "type": null, "qos": "", "error": null }))
            .collect();
        let mut event = status(&state);
        event["topics"] = topics.into();
        event["messages"] = json!(std::mem::take(&mut state.arrivals));
        event["time"] = json!(self.started.elapsed().as_secs_f64());
        event
    }
}

fn status(state: &State) -> Value {
    json!({
        "connected": state.topics.is_some(),
        "connection_error": state.connection_error,
        "recording": state.recording,
        "last_recording": state.last_recording,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::losses::Losses;
    use dora_message::{metadata::Parameter, uhlc};

    fn stamped(nanos: i64) -> Metadata {
        let mut metadata = Metadata::new(uhlc::HLC::default().new_timestamp());
        metadata
            .parameters
            .insert("stamp_ns".into(), Parameter::Integer(nanos));
        metadata
    }

    #[test]
    fn events_hold_each_arrival_of_observed_topics_once() {
        let shared = Shared::new(None);
        shared.lock().topics = Some(BTreeSet::from(["arm/state".into(), "cam/image".into()]));
        shared.lock().subscriptions = BTreeMap::from([
            ("arm/state".into(), Some("stamp_ns".into())),
            ("cam/image".into(), None),
        ]);

        shared.observe("arm/state", &stamped(5));
        shared.observe("cam/image", &stamped(6));
        shared.observe("other/output", &stamped(7));

        let event = shared.take_event();
        assert_eq!(event["connected"], true);
        assert_eq!(event["topics"][0]["name"], "arm/state");
        assert_eq!(event["messages"]["arm/state"][0][1], 5);
        assert_eq!(event["messages"]["cam/image"][0][1], Value::Null);
        assert!(event["messages"].get("other/output").is_none());
        assert!(event["messages"]["arm/state"][0][0].as_f64() <= event["time"].as_f64());
        assert_eq!(shared.take_event()["messages"], json!({}));
    }

    #[test]
    fn the_next_message_reaches_everybody_who_waits_for_it() {
        let shared = Shared::new(None);
        assert!(shared.next_message("cam/image").is_none());
        shared.lock().subscriptions = BTreeMap::from([("cam/image".into(), None)]);
        assert!(!shared.observe("cam/image", &stamped(1)));
        let mut first = shared.next_message("cam/image").unwrap();
        let mut second = shared.next_message("cam/image").unwrap();

        assert!(shared.observe("cam/image", &stamped(2)));
        shared.deliver("cam/image", 100, &stamped(2), b"x");

        assert_eq!(first.try_recv().unwrap(), second.try_recv().unwrap());
        assert!(!shared.observe("cam/image", &stamped(3)));
    }

    #[test]
    fn a_finished_recording_reports_what_is_missing() {
        let active = || ActiveRecording {
            id: "rec".into(),
            started_at: 1.0,
        };
        let mut losses = Losses::default();
        losses.overflowed.insert("arm/state".into(), 2);
        let summary = Summary {
            reason: "stop requested",
            messages: 10,
            losses,
            silent: BTreeSet::from(["cam/image".into()]),
        };

        let saved = FinishedRecording::new(active(), 2.0, Ok(summary));
        let failed = FinishedRecording::new(active(), 2.0, Err(eyre::eyre!("disk full")));

        assert_eq!((saved.messages, saved.warnings.len()), (Some(10), 2));
        assert!(saved.error.is_none());
        assert_eq!(failed.error.as_deref(), Some("disk full"));
    }
}
