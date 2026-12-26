//! Receives messages from the dataflow and hands them to a writer thread.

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
use dora_node_api::{DoraArray, Event, arrow_utils, arrow_v59::datatypes::DataType};
use eyre::{Result, WrapErr, eyre};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
    sync::{
        atomic::{AtomicBool, Ordering},
        mpsc::RecvTimeoutError,
    },
    thread,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

const POLL_INTERVAL: Duration = Duration::from_millis(50);
/// `EventStream::recv_timeout` reports its timeout as an error with this prefix.
/// If it changes, timeouts show up as errors instead of errors being hidden.
const TIMEOUT_PREFIX: &str = "Timeout event stream error";

pub struct Summary {
    pub reason: &'static str,
    pub messages: u64,
    pub losses: Losses,
    /// Recorded topics that never sent a message.
    pub silent: BTreeSet<String>,
}

struct Message {
    topic: String,
    log_time: u64,
    metadata: Metadata,
    payload: Vec<u8>,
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
    let info = BTreeMap::from([
        ("dataflow_id".into(), node.dataflow_id().to_string()),
        ("inputs".into(), serde_json::to_string(&wiring)?),
    ]);
    let yaml = descriptor::redacted_yaml(node.dataflow_descriptor()?)?;
    let sink = Sink::create(output, info, &yaml)?;
    println!("recording {} topics to {}", wiring.len(), output.display());

    let (sender, receiver) = buffer::bounded(buffer_size);
    let writer = thread::spawn(move || write_all(sink, receiver));

    let mut intake = Intake {
        silent: wiring.values().cloned().collect(),
        wiring,
        sender,
        losses: Losses::default(),
    };
    let mut stopping: Option<(u64, Drain)> = None;
    let reason = loop {
        let event = events.recv_timeout(POLL_INTERVAL);
        let now = unix_nanos();
        if stopping.is_none() && stop.load(Ordering::Relaxed) {
            stopping = Some((now, Drain::new(intake.wiring.keys().cloned())));
        }
        match event {
            None => break "dataflow ended",
            Some(Event::Input { id, metadata, data }) => {
                let mut in_recording = true;
                if let Some((stop_time, drain)) = &mut stopping {
                    in_recording = metadata::publish_nanos(&metadata) <= *stop_time;
                    if !in_recording {
                        drain.on_message_after_stop(&id);
                    }
                }
                if in_recording && !intake.accept(&id, metadata, now, || encode(data)) {
                    break "write error";
                }
            }
            Some(Event::Error(error)) if error.starts_with(TIMEOUT_PREFIX) => {}
            Some(Event::Error(error)) => {
                if intake.losses.add_error(&error) {
                    eprintln!("warning: dora reported: {error}");
                }
            }
            // `Stop` is followed by the inputs that are still queued.
            Some(_) => {}
        }
        if let Some((stop_time, drain)) = &stopping
            && let since_stop = Duration::from_nanos(now.saturating_sub(*stop_time))
            && let Some(cut_off) = drain.finished(since_stop, events.is_empty())
        {
            intake.losses.cut_off = cut_off.iter().map(|id| intake.wiring[id].clone()).collect();
            break "stop requested";
        }
    };

    let Intake {
        wiring,
        sender,
        mut losses,
        silent,
    } = intake;
    for (id, count) in events.drain_drop_counts() {
        if let Some(topic) = wiring.get(id.as_str()) {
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

/// Queues received messages for the writer and keeps track of what is missing.
struct Intake {
    wiring: Wiring,
    sender: buffer::Sender<Message>,
    losses: Losses,
    /// Topics without any message so far.
    silent: BTreeSet<String>,
}

impl Intake {
    /// Returns `false` when the writer has failed.
    fn accept(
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
}

/// Arrow IPC stream of the data, or nothing for a message without data. Takes
/// the data to release the sender's shared memory as early as possible.
fn encode(data: DoraArray) -> Result<Vec<u8>> {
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

fn unix_nanos() -> u64 {
    let now = SystemTime::now().duration_since(UNIX_EPOCH);
    now.expect("the clock is after 1970").as_nanos() as u64
}

#[cfg(test)]
mod tests {
    use super::*;
    use dora_message::uhlc;

    #[test]
    fn a_message_that_cannot_be_encoded_does_not_end_the_recording() {
        let (sender, receiver) = buffer::bounded(1 << 20);
        let mut intake = Intake {
            wiring: Wiring::from([("in".into(), "cam/image".into())]),
            sender,
            losses: Losses::default(),
            silent: BTreeSet::from(["cam/image".into()]),
        };
        let metadata = || Metadata::new(uhlc::HLC::default().new_timestamp());
        let tmp = tempfile::tempdir().unwrap();
        let sink = Sink::create(&tmp.path().join("rec"), BTreeMap::new(), "").unwrap();

        assert!(intake.accept("in", metadata(), 1, || Ok(vec![1])));
        assert!(intake.accept("in", metadata(), 2, || Err(eyre!("unsupported type"))));
        assert!(intake.accept("in", metadata(), 3, || Ok(vec![3])));
        assert!(intake.accept("not-selected", metadata(), 4, || unreachable!()));

        assert_eq!(intake.losses.unencodable["cam/image"], 1);
        drop(intake);
        let sink = write_all(sink, receiver).unwrap();
        assert_eq!(sink.finish(BTreeMap::new()).unwrap(), 2);
    }
}
