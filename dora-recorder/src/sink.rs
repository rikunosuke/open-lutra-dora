//! Writes dora messages to a recording directory (MCAP + `metadata.yaml`).

use crate::metadata;
use dora_message::metadata::Metadata;
use eyre::{Result, WrapErr, eyre};
use mcap::records::MessageHeader;
use serde_json::json;
use std::{
    collections::BTreeMap,
    fs::File,
    io::{BufWriter, Cursor, Seek, Write},
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

/// Prefix of the channels that hold each topic's per-message dora metadata.
pub const METADATA_TOPIC_PREFIX: &str = "_dora/metadata/";
/// Bounds how much data is lost when the process is killed.
pub const FLUSH_INTERVAL: Duration = Duration::from_secs(1);

const CHUNK_SIZE: u64 = 4 << 20;

struct Channel {
    data_id: u16,
    metadata_id: u16,
    count: u32,
}

impl Channel {
    fn add<W: Write + Seek>(writer: &mut mcap::Writer<W>, topic: &str) -> Result<Self> {
        let metadata_topic = format!("{METADATA_TOPIC_PREFIX}{topic}");
        Ok(Self {
            data_id: writer.add_channel(0, topic, "arrow-ipc", &BTreeMap::new())?,
            metadata_id: writer.add_channel(0, &metadata_topic, "json", &BTreeMap::new())?,
            count: 0,
        })
    }

    fn write<W: Write + Seek>(
        &mut self,
        writer: &mut mcap::Writer<W>,
        log_time: u64,
        meta: &Metadata,
        payload: &[u8],
    ) -> Result<()> {
        self.count += 1;
        // The shared sequence number links a message to its metadata.
        let header = |channel_id| MessageHeader {
            channel_id,
            sequence: self.count,
            log_time,
            publish_time: metadata::publish_nanos(meta),
        };
        let json = metadata::to_json(meta).to_string();
        writer.write_to_known_channel(&header(self.metadata_id), json.as_bytes())?;
        writer.write_to_known_channel(&header(self.data_id), payload)?;
        Ok(())
    }
}

fn write_options() -> mcap::WriteOptions {
    mcap::WriteOptions::new()
        .compression(None)
        .chunk_size(Some(CHUNK_SIZE))
        .profile("dora")
        .library("open-lutra-dora-recorder")
}

/// One message in the format of a recording, for display while live.
pub fn single_message(
    topic: &str,
    log_time: u64,
    meta: &Metadata,
    payload: &[u8],
) -> Result<Vec<u8>> {
    let mut writer = write_options().create(Cursor::new(Vec::new()))?;
    Channel::add(&mut writer, topic)?.write(&mut writer, log_time, meta, payload)?;
    writer.finish()?;
    Ok(writer.into_inner().into_inner())
}

pub struct Sink {
    writer: mcap::Writer<BufWriter<File>>,
    path: PathBuf,
    channels: BTreeMap<String, Channel>,
    last_flush: Instant,
    /// First and last `log_time`.
    range: Option<(u64, u64)>,
}

impl Sink {
    /// Creates `dir`, which must not exist yet.
    pub fn create(dir: &Path, info: BTreeMap<String, String>, dataflow_yaml: &str) -> Result<Self> {
        let name = dir
            .file_name()
            .ok_or_else(|| eyre!("invalid output directory"))?;
        if let Some(parent) = dir.parent() {
            std::fs::create_dir_all(parent)?;
        }
        std::fs::create_dir(dir).wrap_err_with(|| format!("cannot create {}", dir.display()))?;
        let path = dir.join(format!("{}_0.mcap", name.to_string_lossy()));
        let mut writer = write_options().create(BufWriter::new(File::create(&path)?))?;
        // Written first so that an interrupted recording still has them.
        writer.write_metadata(&mcap::records::Metadata {
            name: "dora".into(),
            metadata: info,
        })?;
        writer.attach(&mcap::Attachment {
            log_time: 0,
            create_time: 0,
            name: "dataflow.yml".into(),
            media_type: "application/yaml".into(),
            data: dataflow_yaml.as_bytes().into(),
        })?;
        writer.flush()?;
        Ok(Self {
            writer,
            path,
            channels: BTreeMap::new(),
            last_flush: Instant::now(),
            range: None,
        })
    }

    /// `payload` is an Arrow IPC stream, or empty for a message without data.
    pub fn write(
        &mut self,
        topic: &str,
        log_time: u64,
        meta: &Metadata,
        payload: &[u8],
    ) -> Result<()> {
        if !self.channels.contains_key(topic) {
            let channel = Channel::add(&mut self.writer, topic)?;
            self.channels.insert(topic.into(), channel);
        }
        let channel = self.channels.get_mut(topic).expect("inserted above");
        channel.write(&mut self.writer, log_time, meta, payload)?;
        let (first, last) = self.range.unwrap_or((log_time, log_time));
        self.range = Some((first.min(log_time), last.max(log_time)));
        self.flush_if_due()
    }

    pub fn flush_if_due(&mut self) -> Result<()> {
        if self.last_flush.elapsed() >= FLUSH_INTERVAL {
            self.writer.flush()?;
            self.last_flush = Instant::now();
        }
        Ok(())
    }

    /// Closes the MCAP, writes `metadata.yaml`, and returns the message count.
    pub fn finish(mut self, end: BTreeMap<String, String>) -> Result<u64> {
        self.writer.write_metadata(&mcap::records::Metadata {
            name: "dora-end".into(),
            metadata: end,
        })?;
        self.writer.finish()?;
        let file = self
            .writer
            .into_inner()
            .into_inner()
            .map_err(|e| e.into_error())?;
        file.sync_all()?;
        let mcap_name = self
            .path
            .file_name()
            .expect("set in create")
            .to_string_lossy();
        let manifest = manifest(&mcap_name, self.range.unwrap_or((0, 0)), &self.channels);
        std::fs::write(
            self.path.with_file_name("metadata.yaml"),
            serde_yaml::to_string(&manifest)?,
        )?;
        Ok(message_count(&self.channels))
    }
}

fn message_count(channels: &BTreeMap<String, Channel>) -> u64 {
    channels.values().map(|c| u64::from(c.count)).sum()
}

/// The rosbag2-style manifest that the backend's recordings list reads.
fn manifest(
    mcap_name: &str,
    (first, last): (u64, u64),
    channels: &BTreeMap<String, Channel>,
) -> serde_json::Value {
    let topics: Vec<_> = channels
        .iter()
        .map(|(name, channel)| {
            json!({
                "topic_metadata": {
                    "name": name,
                    "type": "arrow-ipc",
                    "serialization_format": "arrow-ipc",
                    "offered_qos_profiles": "",
                },
                "message_count": channel.count,
            })
        })
        .collect();
    json!({
        "rosbag2_bagfile_information": {
            "version": 5,
            "storage_identifier": "mcap",
            "duration": { "nanoseconds": last - first },
            "starting_time": { "nanoseconds_since_epoch": first },
            "message_count": message_count(channels),
            "topics_with_message_count": topics,
            "compression_format": "",
            "compression_mode": "",
            "relative_file_paths": [mcap_name],
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use dora_message::{metadata::Parameter, uhlc};

    #[test]
    fn messages_metadata_and_manifest_are_written() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("nested/rec");
        let mut meta = Metadata::new(uhlc::HLC::default().new_timestamp());
        meta.parameters.insert("seq".into(), Parameter::Integer(7));
        let info = BTreeMap::from([("dataflow_id".into(), "u1".into())]);

        let mut sink = Sink::create(&dir, info, "nodes: []\n").unwrap();
        sink.write("cam/image", 100, &meta, b"payload").unwrap();
        sink.write("cam/tick", 250, &meta, b"").unwrap();
        assert_eq!(sink.finish(BTreeMap::new()).unwrap(), 2);

        let bytes = std::fs::read(dir.join("rec_0.mcap")).unwrap();
        let messages: Vec<_> = mcap::MessageStream::new(&bytes)
            .unwrap()
            .map(Result::unwrap)
            .collect();
        let topics: Vec<_> = messages.iter().map(|m| m.channel.topic.as_str()).collect();
        assert_eq!(
            topics,
            [
                "_dora/metadata/cam/image",
                "cam/image",
                "_dora/metadata/cam/tick",
                "cam/tick"
            ]
        );
        assert_eq!(messages[0].sequence, messages[1].sequence);
        assert_eq!(messages[1].data.as_ref(), b"payload");
        assert_eq!(messages[1].publish_time, metadata::publish_nanos(&meta));
        let json: serde_json::Value = serde_json::from_slice(&messages[0].data).unwrap();
        assert_eq!(json["p"]["seq"]["int"], 7);

        let manifest = std::fs::read_to_string(dir.join("metadata.yaml")).unwrap();
        let manifest: serde_yaml::Value = serde_yaml::from_str(&manifest).unwrap();
        let info = &manifest["rosbag2_bagfile_information"];
        assert_eq!(info["message_count"], 2);
        assert_eq!(info["duration"]["nanoseconds"], 150);
        assert_eq!(
            info["topics_with_message_count"][0]["topic_metadata"]["name"],
            "cam/image"
        );
    }

    #[test]
    fn a_single_message_has_the_format_of_a_recording() {
        let meta = Metadata::new(uhlc::HLC::default().new_timestamp());

        let bytes = single_message("cam/image", 100, &meta, b"payload").unwrap();

        let messages: Vec<_> = mcap::MessageStream::new(&bytes)
            .unwrap()
            .map(Result::unwrap)
            .collect();
        assert_eq!(messages[0].channel.topic, "_dora/metadata/cam/image");
        assert_eq!(messages[1].data.as_ref(), b"payload");
        assert_eq!(messages[0].sequence, messages[1].sequence);
        assert_eq!(
            mcap::Summary::read(&bytes).unwrap().unwrap().channels.len(),
            2
        );
    }

    #[test]
    fn an_existing_directory_is_not_overwritten() {
        let tmp = tempfile::tempdir().unwrap();
        assert!(Sink::create(tmp.path(), BTreeMap::new(), "").is_err());
    }
}
