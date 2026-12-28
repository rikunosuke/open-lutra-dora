//! Stays connected to the robot's dataflow, observes it, and records on request.

use crate::{
    join::{self, Joined, SystemDoraCli, Wiring},
    record::{Received, Recording, encode, receive, take_drop_counts, unix_nanos},
    state::{ActiveRecording, FinishedRecording, Shared},
};
use eyre::Result;
use serde_json::json;
use std::{
    collections::{BTreeMap, BTreeSet},
    env,
    os::unix::process::CommandExt,
    path::PathBuf,
    process,
    sync::{Arc, mpsc},
    thread,
    time::Duration,
};
use tokio::sync::oneshot;

const RETRY_INTERVAL: Duration = Duration::from_secs(2);
/// Hands the last recording to the restarted process, as JSON.
const LAST_RECORDING_ENV: &str = "DORA_RECORDER_LAST_RECORDING";

pub enum StartError {
    AlreadyRecording,
    UnknownTopics(String),
    Failed(String),
}

pub enum Command {
    Start {
        id: String,
        topics: BTreeSet<String>,
        reply: oneshot::Sender<Result<ActiveRecording, StartError>>,
    },
    /// Replies once the files are closed; `None` when nothing is being recorded.
    Stop {
        reply: oneshot::Sender<Option<FinishedRecording>>,
    },
}

pub struct Config {
    pub dataflow: Option<String>,
    pub output_dir: PathBuf,
    pub buffer_size: usize,
}

/// Joins the dataflow, again whenever it has ended. Never returns.
///
/// Dropping an unanswered command tells the API that the robot is not connected.
pub fn run(config: &Config, shared: &Arc<Shared>, commands: &mpsc::Receiver<Command>) {
    loop {
        // An empty selection stands for every topic.
        match join::join(&SystemDoraCli, config.dataflow.as_deref(), &BTreeSet::new()) {
            Ok(joined) => {
                eprintln!("connected to the dataflow ({} topics)", joined.wiring.len());
                {
                    let mut state = shared.lock();
                    state.topics = Some(joined.wiring.values().cloned().collect());
                    state.connection_error = None;
                }
                follow(joined, config, shared, commands);
                shared.lock().topics = None;
                eprintln!("the dataflow has ended");
                while shared.lock().recording.is_some() {
                    thread::sleep(Duration::from_millis(50));
                }
                // Leaves time to answer a pending stop request.
                thread::sleep(RETRY_INTERVAL);
                let error = restart(shared);
                eprintln!("warning: cannot restart to release shared memory: {error}");
            }
            Err(error) => {
                let error = format!("{error:#}");
                let mut state = shared.lock();
                if state.connection_error.as_ref() != Some(&error) {
                    eprintln!("not connected: {error}");
                    state.connection_error = Some(error);
                }
            }
        }
        while commands.try_recv().is_ok() {}
        thread::sleep(RETRY_INTERVAL);
    }
}

/// The recording that the process finished before it restarted itself.
pub fn last_recording_before_restart() -> Option<FinishedRecording> {
    serde_json::from_str(&env::var(LAST_RECORDING_ENV).ok()?).ok()
}

/// Replaces the process with a new one. Returns only on failure.
///
/// zenoh keeps the shared memory of every node it has received from mapped until
/// the process ends, so each dataflow would leave its images behind on the robot.
fn restart(shared: &Shared) -> std::io::Error {
    let last_recording = json!(shared.lock().last_recording).to_string();
    let program = match env::current_exe() {
        Ok(program) => program,
        Err(error) => return error,
    };
    process::Command::new(program)
        .args(env::args_os().skip(1))
        .env(LAST_RECORDING_ENV, last_recording)
        .exec()
}

/// The recording in progress.
struct Current {
    recording: Recording,
    active: ActiveRecording,
    /// When the first stop was requested; the last messages arrive after that.
    stopped_at: Option<u64>,
    stop_replies: Vec<oneshot::Sender<Option<FinishedRecording>>>,
}

/// Receives from the dataflow until it ends.
fn follow(
    joined: Joined,
    config: &Config,
    shared: &Arc<Shared>,
    commands: &mpsc::Receiver<Command>,
) {
    let Joined {
        node,
        mut events,
        wiring,
    } = joined;
    let mut current: Option<Current> = None;
    loop {
        let received = receive(&mut events);
        let now = unix_nanos();

        while let Ok(command) = commands.try_recv() {
            match command {
                Command::Start { id, topics, reply } => {
                    let started = if shared.lock().recording.is_some() {
                        Err(StartError::AlreadyRecording)
                    } else {
                        select(&wiring, &topics).and_then(|selected| {
                            let output = config.output_dir.join(&id);
                            // Losses from before the recording do not concern it.
                            take_drop_counts(&mut events);
                            Recording::start(&node, selected, &output, config.buffer_size)
                                .map_err(|error| StartError::Failed(format!("{error:#}")))
                        })
                    };
                    let answer = started.map(|recording| {
                        let active = ActiveRecording {
                            id,
                            started_at: seconds(now),
                        };
                        shared.lock().recording = Some(active.clone());
                        current = Some(Current {
                            recording,
                            active: active.clone(),
                            stopped_at: None,
                            stop_replies: Vec::new(),
                        });
                        active
                    });
                    let _ = reply.send(answer);
                }
                Command::Stop { reply } => match &mut current {
                    Some(current) => {
                        current.recording.request_stop(now);
                        current.stopped_at.get_or_insert(now);
                        current.stop_replies.push(reply);
                    }
                    None => {
                        let _ = reply.send(None);
                    }
                },
            }
        }

        let mut end = None;
        let mut is_connected = true;
        match received {
            Received::End => {
                end = Some("dataflow ended");
                is_connected = false;
            }
            Received::DaemonLost(error) => {
                if let Some(current) = &mut current {
                    current.recording.add_error(&error);
                }
                end = Some("daemon lost");
                is_connected = false;
            }
            Received::Input { id, metadata, data } => {
                let Some(topic) = wiring.get(&id) else {
                    continue;
                };
                let mut encoded = None;
                let mut data = Some(data);
                if shared.observe(topic, &metadata)
                    && let Some(data) = data.take()
                {
                    let payload = encode(data);
                    if let Ok(payload) = &payload {
                        shared.deliver(topic, now, &metadata, payload);
                    }
                    encoded = Some(payload);
                }
                let payload = || match (encoded, data) {
                    (Some(payload), _) => payload,
                    (None, Some(data)) => encode(data),
                    (None, None) => unreachable!("data is only taken to be encoded"),
                };
                if let Some(current) = &mut current
                    && !current.recording.accept(&id, metadata, now, payload)
                {
                    end = Some("write error");
                }
            }
            Received::Error(error) => match &mut current {
                Some(current) => current.recording.add_error(&error),
                None => eprintln!("warning: dora reported: {error}"),
            },
            Received::Nothing => {}
        }
        if let Some(current) = &mut current
            && end.is_none()
            && current.recording.is_drained(now, events.is_empty())
        {
            end = Some("stop requested");
        }
        if let Some(reason) = end
            && let Some(current) = current.take()
        {
            let dropped = take_drop_counts(&mut events);
            let ended_at = seconds(current.stopped_at.unwrap_or(now));
            let shared = shared.clone();
            // Receiving goes on while the rest is written to disk.
            thread::spawn(move || finish(current, reason, dropped, &shared, ended_at));
        }
        if !is_connected {
            return;
        }
    }
}

fn finish(
    current: Current,
    reason: &'static str,
    dropped: BTreeMap<String, u64>,
    shared: &Shared,
    ended_at: f64,
) {
    let summary = current.recording.finish(reason, dropped);
    let finished = FinishedRecording::new(current.active, ended_at, summary);
    {
        let mut state = shared.lock();
        state.recording = None;
        state.last_recording = Some(finished.clone());
    }
    for reply in current.stop_replies {
        let _ = reply.send(Some(finished.clone()));
    }
}

fn select(wiring: &Wiring, topics: &BTreeSet<String>) -> Result<Wiring, StartError> {
    join::select(wiring.clone(), topics).map_err(|e| StartError::UnknownTopics(format!("{e:#}")))
}

fn seconds(nanos: u64) -> f64 {
    Duration::from_nanos(nanos).as_secs_f64()
}
