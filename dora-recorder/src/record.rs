//! One recording: takes received messages and hands them to a writer thread.

use crate::{
    buffer::{self, Offer},
    descriptor,
    drain::Drain,
    join::{Joined, Wiring},
    losses::Losses,
    metadata,
    sink::{FLUSH_INTERVAL, Sink},
};
use dora_message::metadata::Metadata;
use dora_node_api::{
    DoraArray, DoraNode, Event, EventStream, arrow_utils, arrow_v59::datatypes::DataType,
};
use eyre::{Result, WrapErr, eyre};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
    sync::{
        atomic::{AtomicBool, Ordering},
        mpsc::RecvTimeoutError,
    },
    thread::{self, JoinHandle},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

const POLL_INTERVAL: Duration = Duration::from_millis(50);
/// `EventStream::recv_timeout` reports its timeout as an error with this prefix.
/// If it changes, timeouts show up as errors instead of errors being hidden.
/// The daemon is gone. dora leaves the event stream open in this case.
const DAEMON_LOST_PREFIX: &str = "fatal event stream error: daemon channel broken";
const TIMEOUT_PREFIX: &str = "Timeout event stream error";

pub struct Summary {
    pub reason: &'static str,
    pub messages: u64,
    pub losses: Losses,
    /// Recorded topics that never sent a message.
    pub silent: BTreeSet<String>,
}

pub enum Received {
    Input {
        id: String,
        metadata: Metadata,
        data: DoraArray,
    },
    Error(String),
    /// Nothing of interest arrived for a short time.
    Nothing,
    /// The dataflow has ended.
    End,
    /// The daemon ended without ending the dataflow first, e.g. because it crashed.
    DaemonLost(String),
}

/// Waits briefly for the next event of the dataflow.
pub fn receive(events: &mut EventStream) -> Received {
    match events.recv_timeout(POLL_INTERVAL) {
        None => Received::End,
        Some(Event::Input { id, metadata, data }) => Received::Input {
            id: id.to_string(),
            metadata,
            data,
        },
        Some(Event::Error(error)) if error.starts_with(DAEMON_LOST_PREFIX) => {
            Received::DaemonLost(error)
        }
        Some(Event::Error(error)) if !error.starts_with(TIMEOUT_PREFIX) => Received::Error(error),
        // `Stop` is followed by the inputs that are still queued.
        Some(_) => Received::Nothing,
    }
}

/// Records into the new directory `output` until `stop` is set or the dataflow
/// ends. At most `buffer_size` bytes wait for the disk.
pub fn record(
    joined: Joined,
    output: &Path,
    buffer_size: usize,
    stop: &AtomicBool,
) -> Result<Summary> {
    let Joined {
        node,
        mut events,
        wiring,
    } = joined;
    let topic_count = wiring.len();
    let mut recording = Recording::start(&node, wiring, output, buffer_size)?;
    println!("recording {topic_count} topics to {}", output.display());
    let reason = loop {
        let received = receive(&mut events);
        let now = unix_nanos();
        if stop.load(Ordering::Relaxed) {
            recording.request_stop(now);
        }
        match received {
            Received::End => break "dataflow ended",
            Received::DaemonLost(error) => {
                recording.add_error(&error);
                break "daemon lost";
            }
            Received::Input { id, metadata, data } => {
                if !recording.accept(&id, metadata, now, || encode(data)) {
                    break "write error";
                }
            }
            Received::Error(error) => recording.add_error(&error),
            Received::Nothing => {}
        }
        if recording.is_drained(now, events.is_empty()) {
            break "stop requested";
        }
    };
    recording.finish(reason, take_drop_counts(&mut events))
}

/// Messages per input that dora discarded since the last call because its queue was full.
pub fn take_drop_counts(events: &mut EventStream) -> BTreeMap<String, u64> {
    let counts = events.drain_drop_counts().into_iter();
    counts.map(|(id, count)| (id.to_string(), count)).collect()
}

/// Keeps track of what is missing while the writer thread stores the messages.
pub struct Recording {
    /// The recorded inputs.
    wiring: Wiring,
    sender: buffer::Sender<Message>,
    writer: JoinHandle<Result<Sink>>,
    losses: Losses,
    /// Topics without any message so far.
    silent: BTreeSet<String>,
    /// Time of the stop request.
    stopping: Option<(u64, Drain)>,
}

struct Message {
    topic: String,
    log_time: u64,
    metadata: Metadata,
    payload: Vec<u8>,
}

impl Recording {
    /// Creates the directory `output`. At most `buffer_size` bytes wait for the disk.
    pub fn start(
        node: &DoraNode,
        wiring: Wiring,
        output: &Path,
        buffer_size: usize,
    ) -> Result<Self> {
        let info = BTreeMap::from([
            ("dataflow_id".into(), node.dataflow_id().to_string()),
            ("inputs".into(), serde_json::to_string(&wiring)?),
        ]);
        let yaml = descriptor::redacted_yaml(node.dataflow_descriptor()?)?;
        let sink = Sink::create(output, info, &yaml)?;
        Ok(Self::with_sink(sink, wiring, buffer_size))
    }

    fn with_sink(sink: Sink, wiring: Wiring, buffer_size: usize) -> Self {
        let (sender, receiver) = buffer::bounded(buffer_size);
        Self {
            silent: wiring.values().cloned().collect(),
            wiring,
            sender,
            writer: thread::spawn(move || write_all(sink, receiver)),
            losses: Losses::default(),
            stopping: None,
        }
    }

    /// Messages sent after `now` are no longer recorded. Further calls have no effect.
    pub fn request_stop(&mut self, now: u64) {
        if self.stopping.is_none() {
            self.stopping = Some((now, Drain::new(self.wiring.keys().cloned())));
        }
    }

    /// Whether everything sent before the stop request has been received, or
    /// waiting for it took too long.
    pub fn is_drained(&mut self, now: u64, queues_empty: bool) -> bool {
        let Some((stop_time, drain)) = &self.stopping else {
            return false;
        };
        let since_stop = Duration::from_nanos(now.saturating_sub(*stop_time));
        let Some(cut_off) = drain.finished(since_stop, queues_empty) else {
            return false;
        };
        self.losses.cut_off = cut_off.iter().map(|id| self.wiring[id].clone()).collect();
        true
    }

    /// Queues a message for the writer. Returns `false` when the writer has failed.
    pub fn accept(
        &mut self,
        id: &str,
        metadata: Metadata,
        now: u64,
        encode: impl FnOnce() -> Result<Vec<u8>>,
    ) -> bool {
        // Inputs that were not selected for this recording are not in the wiring.
        let Some(topic) = self.wiring.get(id) else {
            return true;
        };
        if let Some((stop_time, drain)) = &mut self.stopping
            && metadata::publish_nanos(&metadata) > *stop_time
        {
            drain.on_message_after_stop(id);
            return true;
        }
        self.silent.remove(topic);
        let payload = match encode() {
            Ok(payload) => payload,
            Err(error) => {
                let count = self.losses.unencodable.entry(topic.clone()).or_default();
                *count += 1;
                if *count == 1 {
                    eprintln!("warning: cannot encode a message of {topic}: {error:#}");
                }
                return true;
            }
        };
        let size = payload.len();
        let message = Message {
            topic: topic.clone(),
            log_time: now,
            metadata,
            payload,
        };
        match self.sender.offer(size, message) {
            Offer::Accepted => true,
            Offer::Full => {
                *self.losses.overflowed.entry(topic.clone()).or_default() += 1;
                true
            }
            Offer::Closed => false,
        }
    }

    pub fn add_error(&mut self, error: &str) {
        if self.losses.add_error(error) {
            eprintln!("warning: dora reported: {error}");
        }
    }

    /// Waits until everything is on disk and closes the files. `dropped` are
    /// the counts of [`take_drop_counts`] for the time of the recording.
    pub fn finish(self, reason: &'static str, dropped: BTreeMap<String, u64>) -> Result<Summary> {
        let Self {
            wiring,
            sender,
            writer,
            mut losses,
            silent,
            ..
        } = self;
        for (id, count) in dropped {
            if let Some(topic) = wiring.get(&id) {
                *losses.overflowed.entry(topic.clone()).or_default() += count;
            }
        }
        drop(sender); // Lets the writer finish once everything is written.
        let sink = writer
            .join()
            .map_err(|_| eyre!("the writer thread panicked"))??;
        let mut end = losses.to_metadata();
        end.insert("reason".into(), reason.into());
        Ok(Summary {
            reason,
            messages: sink.finish(end)?,
            losses,
            silent,
        })
    }
}

/// Arrow IPC stream of the data, or nothing for a message without data. Takes
/// the data to release the sender's shared memory as early as possible.
pub fn encode(data: DoraArray) -> Result<Vec<u8>> {
    if data.is_empty() && *data.as_array().data_type() == DataType::Null {
        return Ok(Vec::new());
    }
    arrow_utils::ipc_encode::encode_ipc_to_vec(&data)
}

fn write_all(mut sink: Sink, receiver: buffer::Receiver<Message>) -> Result<Sink> {
    loop {
        let written = receiver.handle_next(FLUSH_INTERVAL, |m| {
            sink.write(&m.topic, m.log_time, &m.metadata, &m.payload)
        });
        match written {
            Ok(result) => result,
            Err(RecvTimeoutError::Timeout) => sink.flush_if_due(),
            Err(RecvTimeoutError::Disconnected) => return Ok(sink),
        }
        .wrap_err("failed to write the recording")?;
    }
}

pub fn unix_nanos() -> u64 {
    let now = SystemTime::now().duration_since(UNIX_EPOCH);
    now.expect("the clock is after 1970").as_nanos() as u64
}

#[cfg(test)]
mod tests {
    use super::*;
    use dora_message::uhlc;

    fn metadata() -> Metadata {
        Metadata::new(uhlc::HLC::default().new_timestamp())
    }

    fn recording(dir: &Path) -> Recording {
        let sink = Sink::create(&dir.join("rec"), BTreeMap::new(), "").unwrap();
        let wiring = Wiring::from([("in".into(), "cam/image".into())]);
        Recording::with_sink(sink, wiring, 1 << 20)
    }

    #[test]
    fn a_message_that_cannot_be_encoded_does_not_end_the_recording() {
        let tmp = tempfile::tempdir().unwrap();
        let mut recording = recording(tmp.path());

        assert!(recording.accept("in", metadata(), 1, || Ok(vec![1])));
        assert!(recording.accept("in", metadata(), 2, || Err(eyre!("unsupported type"))));
        assert!(recording.accept("in", metadata(), 3, || Ok(vec![3])));
        assert!(recording.accept("not-selected", metadata(), 4, || unreachable!()));

        let summary = recording.finish("stop requested", BTreeMap::new()).unwrap();
        assert_eq!(summary.losses.unencodable["cam/image"], 1);
        assert_eq!(summary.messages, 2);
        assert!(summary.silent.is_empty());
    }

    #[test]
    fn only_messages_sent_before_the_stop_are_recorded() {
        let tmp = tempfile::tempdir().unwrap();
        let mut recording = recording(tmp.path());
        let before = metadata();
        assert!(!recording.is_drained(unix_nanos(), true));

        let stop_time = unix_nanos();
        recording.request_stop(stop_time);
        std::thread::sleep(Duration::from_millis(2));
        assert!(recording.accept("in", metadata(), 1, || unreachable!()));
        assert!(recording.accept("in", before, 2, || Ok(vec![1])));

        assert!(!recording.is_drained(stop_time + 1, false));
        assert!(recording.is_drained(stop_time + 2_000_000_000, false));
        let dropped = BTreeMap::from([("in".into(), 3), ("not-selected".into(), 5)]);
        let summary = recording.finish("stop requested", dropped).unwrap();
        assert_eq!(summary.messages, 1);
        assert_eq!(
            summary.losses.overflowed,
            BTreeMap::from([("cam/image".into(), 3)])
        );
        assert!(summary.losses.cut_off.is_empty());
    }
}
