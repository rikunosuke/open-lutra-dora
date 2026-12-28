//! Records the outputs of a running dora dataflow to MCAP.

mod api;
mod buffer;
mod descriptor;
mod drain;
mod join;
mod losses;
mod metadata;
mod record;
mod robot;
mod sink;
mod state;

use clap::{Args, Parser, Subcommand};
use eyre::{Result, WrapErr, ensure};
use std::{
    collections::BTreeSet,
    io::IsTerminal,
    os::{
        linux::net::SocketAddrExt,
        unix::net::{SocketAddr, UnixListener},
    },
    path::PathBuf,
    process::ExitCode,
    sync::{Arc, atomic::AtomicBool},
};
use tracing_subscriber::EnvFilter;

#[derive(Parser)]
#[command(version, about)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// List the topics (`<node>/<output>`) of a running dataflow
    Topics {
        #[command(flatten)]
        dataflow: DataflowArg,
    },
    /// Join a running dataflow and record it until SIGINT or SIGTERM
    Record {
        #[command(flatten)]
        dataflow: DataflowArg,
        /// Topic to record; repeat for several (default: all)
        #[arg(long = "topic")]
        topics: Vec<String>,
        /// Recording directory to create
        #[arg(long)]
        output: PathBuf,
        /// Memory for messages that wait for the disk; more are discarded and reported
        #[arg(long, default_value_t = 256)]
        buffer_mb: usize,
    },
    /// Stay connected to the dataflow and record on request of the backend
    Serve {
        #[command(flatten)]
        dataflow: DataflowArg,
        /// Directory that holds the recordings
        #[arg(long, env = "OUTPUT_DIR")]
        output_dir: PathBuf,
        #[arg(long, env = "HOST", default_value = "127.0.0.1")]
        host: String,
        #[arg(long, env = "PORT", default_value_t = 8001)]
        port: u16,
        /// Same as for `record`
        #[arg(long, default_value_t = 256)]
        buffer_mb: usize,
    },
    /// Print the node to add to the robot's YAML when it is started with `dora run`
    Declare {
        /// Topic to receive; repeat for several
        #[arg(long = "topic", required = true)]
        topics: Vec<String>,
    },
}

#[derive(Args)]
struct DataflowArg {
    /// Name or UUID (default: the only running dataflow; unused without a coordinator)
    #[arg(long, env = "DORA_DATAFLOW")]
    dataflow: Option<String>,
}

impl DataflowArg {
    /// Compose passes an unset variable as an empty one.
    fn name(self) -> Option<String> {
        self.dataflow.filter(|name| !name.is_empty())
    }
}

/// The recording was saved, but messages are known to be missing.
const EXIT_INCOMPLETE: u8 = 3;

/// Shows dora's warnings except two that also appear on every healthy start.
/// `RUST_LOG` overrides it.
const LOG_FILTER: &str = "warn,zenoh_shm::watchdog::periodic_task=error,\
    zenoh::net::runtime::orchestrator=error";

fn main() -> ExitCode {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| LOG_FILTER.into());
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_ansi(std::io::stderr().is_terminal())
        .with_writer(std::io::stderr)
        .init();
    match run(Cli::parse().command) {
        Ok(code) => code,
        Err(error) => {
            eprintln!("error: {error:#}");
            ExitCode::FAILURE
        }
    }
}

fn run(command: Command) -> Result<ExitCode> {
    match command {
        Command::Topics { dataflow } => {
            for topic in join::list_topics(&join::SystemDoraCli, dataflow.name().as_deref())? {
                println!("{topic}");
            }
            Ok(ExitCode::SUCCESS)
        }
        Command::Record {
            dataflow,
            topics,
            output,
            buffer_mb,
        } => record_until_signalled(
            dataflow.name().as_deref(),
            topics.into_iter().collect(),
            output,
            buffer_mb << 20,
        ),
        Command::Serve {
            dataflow,
            output_dir,
            host,
            port,
            buffer_mb,
        } => {
            let _lock = lock()?;
            let config = robot::Config {
                dataflow: dataflow.name(),
                output_dir,
                buffer_size: buffer_mb << 20,
            };
            api::serve(&host, port, config)?;
            Ok(ExitCode::SUCCESS)
        }
        Command::Declare { topics } => {
            let topics = topics.into_iter().collect();
            print!("{}", join::declaration(&topics)?);
            Ok(ExitCode::SUCCESS)
        }
    }
}

fn record_until_signalled(
    dataflow: Option<&str>,
    topics: BTreeSet<String>,
    output: PathBuf,
    buffer_size: usize,
) -> Result<ExitCode> {
    ensure!(!output.exists(), "{} already exists", output.display());
    let stop = Arc::new(AtomicBool::new(false));
    for signal in [signal_hook::consts::SIGINT, signal_hook::consts::SIGTERM] {
        signal_hook::flag::register(signal, stop.clone())?;
    }
    let _lock = lock()?;

    let joined = join::join(&join::SystemDoraCli, dataflow, &topics)?;
    let summary = record::record(joined, &output, buffer_size, &stop)?;

    println!(
        "recorded {} messages ({})",
        summary.messages, summary.reason
    );
    // Not a loss by itself: some outputs only send on certain events.
    for topic in &summary.silent {
        eprintln!("note: no messages arrived for {topic}");
    }
    if summary.losses.is_empty() {
        return Ok(ExitCode::SUCCESS);
    }
    for warning in summary.losses.warnings() {
        eprintln!("warning: {warning}");
    }
    eprintln!("warning: the recording is incomplete");
    Ok(ExitCode::from(EXIT_INCOMPLETE))
}

/// Allows one recorder per robot: a second one could replace the node that the
/// first is recording with. The name is scoped to the network namespace, which
/// every recorder has to share with the dora daemon, and is freed on exit.
fn lock() -> Result<UnixListener> {
    let address = SocketAddr::from_abstract_name("open-lutra-dora-recorder")?;
    UnixListener::bind_addr(&address).wrap_err("another recorder is already running")
}
