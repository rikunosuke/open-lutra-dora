//! Gets the recorder wired into the robot's dataflow without editing its YAML.
//!
//! With a coordinator (`dora up` + `dora start`), the recorder adds its own
//! dynamic node to the running dataflow. Without one (`dora run`), a running
//! dataflow cannot be changed, so the robot's YAML must declare the node.

use dora_message::config::InputMapping;
use dora_node_api::{DoraNode, EventStream};
use eyre::{Result, WrapErr, bail, ensure, eyre};
use serde::Deserialize;
use serde_json::json;
use std::{
    collections::{BTreeMap, BTreeSet},
    io::Write,
    net::{TcpStream, ToSocketAddrs},
    process::Command,
    time::Duration,
};

/// Node id that a robot's own YAML uses to declare the recorder.
pub const DECLARED_NODE_ID: &str = "lutra-recorder";
/// Start of the node id that the recorder adds by itself. It differs from
/// [`DECLARED_NODE_ID`] so that replacing it never touches the robot's nodes.
const ADDED_NODE_PREFIX: &str = "lutra-recorder-auto";

/// dora's default of 10 overflows when the recorder stalls briefly.
const QUEUE_SIZE: u32 = 1000;

/// Maps an input id of the recorder node to its topic (`<node>/<output>`).
pub type Wiring = BTreeMap<String, String>;

pub struct Joined {
    pub node: DoraNode,
    pub events: EventStream,
    /// The inputs to record.
    pub wiring: Wiring,
}

/// Access to the `dora` command line tool.
pub trait DoraCli {
    fn run(&self, args: &[&str]) -> Result<String>;
}

pub struct SystemDoraCli;

impl DoraCli for SystemDoraCli {
    fn run(&self, args: &[&str]) -> Result<String> {
        let output = Command::new("dora")
            .args(args)
            .output()
            .wrap_err("failed to run the `dora` command")?;
        ensure!(
            output.status.success(),
            "`dora {}` failed: {}",
            args.join(" "),
            String::from_utf8_lossy(&output.stderr).trim()
        );
        Ok(String::from_utf8(output.stdout)?)
    }
}

#[derive(Deserialize)]
struct Dataflow {
    uuid: String,
    #[serde(default)]
    name: Option<String>,
}

#[derive(Deserialize)]
struct NodeStatus {
    node: String,
}

#[derive(Deserialize)]
struct Output {
    node: String,
    name: String,
    /// `<node>/<input>` of each receiver.
    subscribers: Vec<String>,
}

impl Output {
    fn topic(&self) -> String {
        format!("{}/{}", self.node, self.name)
    }

    fn feeds(&self, node_id: &str) -> bool {
        self.subscribers
            .iter()
            .any(|s| s.split_once('/').is_some_and(|(node, _)| node == node_id))
    }
}

/// Joins the running dataflow. An empty `topics` selects every output.
pub fn join(
    cli: &dyn DoraCli,
    dataflow: Option<&str>,
    topics: &BTreeSet<String>,
) -> Result<Joined> {
    // `dora run` does not register its dataflow with a coordinator, even if
    // one is running.
    let uuid = if coordinator_is_reachable() {
        resolve_dataflow(cli, dataflow)?
    } else {
        None
    };
    if let Some(uuid) = uuid {
        ensure_added(cli, &uuid, topics)?;
        return select_inputs(connect(&added_node_id(&uuid))?, topics);
    }
    eprintln!(
        "no dataflow found on a dora coordinator; joining as `{DECLARED_NODE_ID}` from the robot's YAML"
    );
    let connection = connect(DECLARED_NODE_ID).wrap_err_with(|| {
        format!(
            "could not join the dataflow; start the robot with `dora up` and `dora start`, or \
             declare the `{DECLARED_NODE_ID}` node in its YAML (see `dora-recorder declare`)"
        )
    })?;
    select_inputs(connection, topics)
}

/// Lists every topic of the dataflow. Needs a coordinator.
pub fn list_topics(cli: &dyn DoraCli, dataflow: Option<&str>) -> Result<Vec<String>> {
    let uuid = resolve_dataflow(cli, dataflow)?.ok_or_else(|| eyre!("no dataflow is running"))?;
    Ok(outputs(cli, &uuid)?.iter().map(Output::topic).collect())
}

/// The recorder node as an item for the `nodes:` list of the robot's YAML.
pub fn declaration(topics: &BTreeSet<String>) -> Result<String> {
    let yaml = serde_yaml::to_string(&[node(DECLARED_NODE_ID, topics)])?;
    Ok(yaml.lines().map(|line| format!("  {line}\n")).collect())
}

/// dora finds a dynamic node by its id alone, so the id must differ between
/// the dataflows of a daemon.
fn added_node_id(uuid: &str) -> String {
    format!("{ADDED_NODE_PREFIX}-{uuid}")
}

fn node(id: &str, topics: &BTreeSet<String>) -> serde_json::Value {
    let inputs: BTreeMap<_, _> = topics
        .iter()
        .map(|topic| (topic, json!({ "source": topic, "queue_size": QUEUE_SIZE })))
        .collect();
    json!({ "id": id, "path": "dynamic", "inputs": inputs })
}

fn coordinator_is_reachable() -> bool {
    let var = |name: &str, default: &str| std::env::var(name).unwrap_or_else(|_| default.into());
    let address = format!(
        "{}:{}",
        var("DORA_COORDINATOR_ADDR", "127.0.0.1"),
        var("DORA_COORDINATOR_PORT", "6013")
    );
    address.to_socket_addrs().is_ok_and(|mut addresses| {
        addresses.any(|a| TcpStream::connect_timeout(&a, Duration::from_secs(2)).is_ok())
    })
}

/// UUID of the wanted dataflow, or `None` if none is named and none is running.
fn resolve_dataflow(cli: &dyn DoraCli, wanted: Option<&str>) -> Result<Option<String>> {
    let running: Vec<Dataflow> =
        json_lines(&cli.run(&["list", "--status", "running", "--format", "json"])?)?;
    let names = || {
        let names: Vec<_> = running
            .iter()
            .map(|d| d.name.as_deref().unwrap_or(&d.uuid))
            .collect();
        names.join(", ")
    };
    match (wanted, running.as_slice()) {
        (None, []) => Ok(None),
        (Some(wanted), []) => bail!("dataflow `{wanted}` is not running"),
        (None, [only]) => Ok(Some(only.uuid.clone())),
        (None, _) => bail!("several dataflows are running, choose one of: {}", names()),
        (Some(wanted), _) => {
            let found = running
                .iter()
                .find(|d| d.uuid == wanted || d.name.as_deref() == Some(wanted));
            match found {
                Some(dataflow) => Ok(Some(dataflow.uuid.clone())),
                None => bail!("dataflow `{wanted}` is not running; running: {}", names()),
            }
        }
    }
}

/// Makes sure the dataflow has the recorder's own node and that it receives exactly
/// the selected topics. The node outlives a recording, but not a dataflow restart.
fn ensure_added(cli: &dyn DoraCli, uuid: &str, topics: &BTreeSet<String>) -> Result<()> {
    let outputs = outputs(cli, uuid)?;
    let available: BTreeSet<String> = outputs.iter().map(Output::topic).collect();
    let selected = if topics.is_empty() {
        &available
    } else {
        topics
    };
    ensure_known(selected, &available)?;
    ensure!(
        !selected.is_empty(),
        "the dataflow has no outputs to record"
    );

    let node_id = added_node_id(uuid);
    let nodes: Vec<NodeStatus> =
        json_lines(&cli.run(&["node", "list", "--dataflow", uuid, "--format", "json"])?)?;
    if nodes.iter().any(|n| n.node == node_id) {
        let wired: BTreeSet<String> = outputs
            .iter()
            .filter(|o| o.feeds(&node_id))
            .map(Output::topic)
            .collect();
        if wired == *selected {
            return Ok(());
        }
        cli.run(&["node", "remove", "--dataflow", uuid, &node_id])?;
    }

    let mut file = tempfile::Builder::new().suffix(".yml").tempfile()?;
    file.write_all(serde_yaml::to_string(&node(&node_id, selected))?.as_bytes())?;
    let path = file.path().to_str().expect("temporary paths are ASCII");
    cli.run(&["node", "add", "--dataflow", uuid, "--from-yaml", path])?;
    Ok(())
}

fn outputs(cli: &dyn DoraCli, uuid: &str) -> Result<Vec<Output>> {
    json_lines(&cli.run(&["topic", "list", "--dataflow", uuid, "--format", "json"])?)
}

fn connect(node_id: &str) -> Result<(DoraNode, EventStream)> {
    Ok(DoraNode::init_from_node_id(node_id.parse()?)?)
}

fn select_inputs(
    (node, events): (DoraNode, EventStream),
    topics: &BTreeSet<String>,
) -> Result<Joined> {
    let wiring = node
        .node_config()
        .inputs
        .iter()
        .filter_map(|(id, input)| match &input.mapping {
            InputMapping::User(m) => Some((id.to_string(), format!("{}/{}", m.source, m.output))),
            _ => None,
        })
        .collect();
    let wiring = select(wiring, topics)?;
    Ok(Joined {
        node,
        events,
        wiring,
    })
}

/// Keeps the inputs that carry `topics`, or all of them when `topics` is empty.
fn select(mut wiring: Wiring, topics: &BTreeSet<String>) -> Result<Wiring> {
    if !topics.is_empty() {
        ensure_known(topics, &wiring.values().cloned().collect())?;
        wiring.retain(|_, topic| topics.contains(topic));
    }
    ensure!(!wiring.is_empty(), "the recorder node has no inputs");
    Ok(wiring)
}

fn ensure_known(wanted: &BTreeSet<String>, available: &BTreeSet<String>) -> Result<()> {
    let join = |topics: Vec<&String>| topics.into_iter().cloned().collect::<Vec<_>>().join(", ");
    let unknown: Vec<_> = wanted.difference(available).collect();
    ensure!(
        unknown.is_empty(),
        "topics not available: {}; available: {}",
        join(unknown),
        join(available.iter().collect())
    );
    Ok(())
}

fn json_lines<T: for<'de> Deserialize<'de>>(text: &str) -> Result<Vec<T>> {
    text.lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| {
            serde_json::from_str(line).wrap_err_with(|| format!("unexpected dora output: {line}"))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::RefCell;

    /// Answers the listing commands and records the ones that change the dataflow.
    #[derive(Default)]
    struct FakeCli {
        dataflows: &'static str,
        nodes: &'static str,
        outputs: &'static str,
        changes: RefCell<Vec<String>>,
        added: RefCell<Option<serde_yaml::Value>>,
    }

    impl DoraCli for FakeCli {
        fn run(&self, args: &[&str]) -> Result<String> {
            match args {
                ["list", ..] => Ok(self.dataflows.into()),
                ["topic", "list", ..] => Ok(self.outputs.into()),
                ["node", "list", ..] => Ok(self.nodes.into()),
                ["node", "remove", "--dataflow", "u1", id] => {
                    self.changes.borrow_mut().push(format!("remove {id}"));
                    Ok(String::new())
                }
                ["node", "add", "--dataflow", "u1", "--from-yaml", path] => {
                    let yaml = serde_yaml::from_str(&std::fs::read_to_string(path)?)?;
                    self.changes.borrow_mut().push("add".into());
                    *self.added.borrow_mut() = Some(yaml);
                    Ok(String::new())
                }
                _ => bail!("unexpected command: {args:?}"),
            }
        }
    }

    const UNWIRED: &str = r#"{"node":"cam","name":"image","subscribers":["viewer/image"]}
{"node":"arm","name":"state","subscribers":["lutra-recorder/arm/state"]}"#;
    const CAM_WIRED: &str = r#"{"node":"cam","name":"image","subscribers":["lutra-recorder-auto-u1/cam/image"]}
{"node":"arm","name":"state","subscribers":[]}"#;
    const ROBOT_NODES: &str = r#"{"node":"cam"}
{"node":"lutra-recorder"}"#;
    const WITH_ADDED: &str = r#"{"node":"cam"}
{"node":"lutra-recorder-auto-u1"}"#;

    fn topics(names: &[&str]) -> BTreeSet<String> {
        names.iter().map(|n| n.to_string()).collect()
    }

    #[test]
    fn adds_the_node_for_every_topic_by_default() {
        let cli = FakeCli {
            nodes: ROBOT_NODES,
            outputs: UNWIRED,
            ..Default::default()
        };

        ensure_added(&cli, "u1", &topics(&[])).unwrap();

        assert_eq!(*cli.changes.borrow(), ["add"]);
        let added = cli.added.borrow().clone().unwrap();
        assert_eq!(added["id"], "lutra-recorder-auto-u1");
        assert_eq!(added["path"], "dynamic");
        assert_eq!(added["inputs"].as_mapping().unwrap().len(), 2);
        assert_eq!(added["inputs"]["cam/image"]["source"], "cam/image");
        assert_eq!(added["inputs"]["cam/image"]["queue_size"], QUEUE_SIZE);
    }

    #[test]
    fn reuses_a_node_that_has_the_same_topics() {
        let cli = FakeCli {
            nodes: WITH_ADDED,
            outputs: CAM_WIRED,
            ..Default::default()
        };

        ensure_added(&cli, "u1", &topics(&["cam/image"])).unwrap();

        assert!(cli.changes.borrow().is_empty());
    }

    #[test]
    fn replaces_a_node_that_has_other_topics() {
        let cli = FakeCli {
            nodes: WITH_ADDED,
            outputs: CAM_WIRED,
            ..Default::default()
        };

        ensure_added(&cli, "u1", &topics(&["arm/state"])).unwrap();

        assert_eq!(
            *cli.changes.borrow(),
            ["remove lutra-recorder-auto-u1", "add"]
        );
    }

    #[test]
    fn unknown_topics_are_rejected_before_changing_the_dataflow() {
        let cli = FakeCli {
            nodes: WITH_ADDED,
            outputs: CAM_WIRED,
            ..Default::default()
        };

        let error = ensure_added(&cli, "u1", &topics(&["arm/typo"]))
            .unwrap_err()
            .to_string();

        assert!(
            error.contains("arm/typo") && error.contains("arm/state"),
            "{error}"
        );
        assert!(cli.changes.borrow().is_empty());
    }

    #[test]
    fn dataflow_is_found_by_name_uuid_or_being_the_only_one() {
        let one = FakeCli {
            dataflows: r#"{"uuid":"u1","name":"robot"}"#,
            ..Default::default()
        };
        for wanted in [None, Some("robot"), Some("u1")] {
            assert_eq!(resolve_dataflow(&one, wanted).unwrap().unwrap(), "u1");
        }
        assert!(resolve_dataflow(&one, Some("other")).is_err());

        let two = FakeCli {
            dataflows: "{\"uuid\":\"u1\",\"name\":\"robot\"}\n{\"uuid\":\"u2\"}",
            ..Default::default()
        };
        assert!(
            resolve_dataflow(&two, None)
                .unwrap_err()
                .to_string()
                .contains("robot, u2")
        );

        // Lets the recorder fall back to a dataflow started with `dora run`.
        let idle = FakeCli::default();
        assert_eq!(resolve_dataflow(&idle, None).unwrap(), None);
        assert!(resolve_dataflow(&idle, Some("robot")).is_err());
    }

    #[test]
    fn declared_wiring_is_filtered_by_the_selected_topics() {
        let wiring = Wiring::from([
            ("a".into(), "cam/image".into()),
            ("b".into(), "arm/state".into()),
        ]);

        assert_eq!(select(wiring.clone(), &topics(&[])).unwrap(), wiring);
        assert_eq!(
            select(wiring.clone(), &topics(&["arm/state"])).unwrap(),
            Wiring::from([("b".into(), "arm/state".into())])
        );
        assert!(select(wiring, &topics(&["arm/typo"])).is_err());
        assert!(select(Wiring::new(), &topics(&[])).is_err());
    }

    #[test]
    fn declaration_can_be_appended_to_the_nodes_list() {
        let robot = "nodes:\n  - id: cam\n    path: cam.py\n    outputs: [image]\n";
        let declaration = declaration(&topics(&["cam/image"])).unwrap();

        let yaml: serde_yaml::Value =
            serde_yaml::from_str(&format!("{robot}{declaration}")).unwrap();

        assert_eq!(yaml["nodes"][0]["id"], "cam");
        assert_eq!(yaml["nodes"][1]["id"], DECLARED_NODE_ID);
        assert_eq!(
            yaml["nodes"][1]["inputs"]["cam/image"]["source"],
            "cam/image"
        );
    }
}
