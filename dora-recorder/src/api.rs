//! HTTP API of the recorder. See docs/domain/recorder_api.md for the contract.

use crate::{
    robot::{self, Command, StartError},
    state::Shared,
};
use axum::{
    Json, Router,
    extract::{Query, State as AxumState},
    http::StatusCode,
    response::{
        IntoResponse, Response, Sse,
        sse::{Event, KeepAlive},
    },
    routing::{get, post, put},
};
use eyre::{Result, WrapErr};
use futures_util::{Stream, stream};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    convert::Infallible,
    path::{Component, Path},
    sync::{Arc, mpsc},
    time::Duration,
};
use tokio::{
    signal::unix::{SignalKind, signal},
    sync::{broadcast, oneshot},
    time::{interval, sleep, timeout},
};

const EVENT_INTERVAL: Duration = Duration::from_millis(500);
/// A topic slower than this looks silent to `GET /message`.
const MESSAGE_TIMEOUT: Duration = Duration::from_secs(1);
/// Events held for a client that does not read them; older ones are dropped.
const CLIENT_QUEUE: usize = 20;

#[derive(Clone)]
struct Api {
    shared: Arc<Shared>,
    commands: mpsc::Sender<Command>,
    events: broadcast::Sender<String>,
}

/// Runs the service until SIGINT or SIGTERM; a recording in progress is saved first.
pub fn serve(host: &str, port: u16, config: robot::Config) -> Result<()> {
    let shared = Arc::new(Shared::new(robot::last_recording_before_restart()));
    let (commands, receiver) = mpsc::channel();
    let robot_shared = shared.clone();
    std::thread::spawn(move || robot::run(&config, &robot_shared, &receiver));
    let api = Api {
        shared,
        commands,
        events: broadcast::channel(CLIENT_QUEUE).0,
    };
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    runtime.block_on(async {
        let listener = tokio::net::TcpListener::bind((host, port))
            .await
            .wrap_err_with(|| format!("cannot listen on {host}:{port}"))?;
        eprintln!("listening on {host}:{port}");
        let mut interrupt = signal(SignalKind::interrupt())?;
        let mut terminate = signal(SignalKind::terminate())?;
        tokio::spawn(publish_events(api.clone()));
        // Not a graceful shutdown: open event streams never end by themselves.
        tokio::select! {
            result = axum::serve(listener, router(api.clone())) => result?,
            _ = interrupt.recv() => {}
            _ = terminate.recv() => {}
        }
        stop(&api).await;
        // Also covers a recording that is being saved because the dataflow ended.
        while api.shared.lock().recording.is_some() {
            sleep(Duration::from_millis(50)).await;
        }
        Ok(())
    })
}

fn router(api: Api) -> Router {
    Router::new()
        .route("/status", get(status))
        .route("/subscriptions", put(set_subscriptions))
        .route("/recordings", post(start_recording))
        .route("/recordings/stop", post(stop_recording))
        .route("/message", get(next_message))
        .route("/events", get(events))
        .with_state(api)
}

async fn publish_events(api: Api) {
    let mut ticks = interval(EVENT_INTERVAL);
    loop {
        ticks.tick().await;
        let event = api.shared.take_event().to_string();
        // Fails when nobody listens.
        let _ = api.events.send(event);
    }
}

async fn status(AxumState(api): AxumState<Api>) -> Json<Value> {
    Json(api.shared.status())
}

#[derive(Deserialize)]
struct SubscribedTopic {
    stamp: Option<String>,
}

#[derive(Deserialize)]
struct Subscriptions {
    topics: BTreeMap<String, SubscribedTopic>,
}

async fn set_subscriptions(
    AxumState(api): AxumState<Api>,
    Json(request): Json<Subscriptions>,
) -> StatusCode {
    let topics = request.topics.into_iter();
    api.shared.lock().subscriptions = topics.map(|(name, topic)| (name, topic.stamp)).collect();
    StatusCode::NO_CONTENT
}

#[derive(Deserialize)]
struct StartRequest {
    id: String,
    topics: BTreeSet<String>,
}

async fn start_recording(
    AxumState(api): AxumState<Api>,
    Json(request): Json<StartRequest>,
) -> Response {
    if !is_directory_name(&request.id) {
        return error(
            StatusCode::UNPROCESSABLE_ENTITY,
            "id must be a plain directory name",
        );
    }
    if request.topics.is_empty() {
        return error(StatusCode::UNPROCESSABLE_ENTITY, "no topics given");
    }
    let (reply, answer) = oneshot::channel();
    let command = Command::Start {
        id: request.id,
        topics: request.topics,
        reply,
    };
    match send(&api, command, answer).await {
        None => {
            let reason = api.shared.lock().connection_error.clone();
            let reason = reason.unwrap_or_else(|| "the dataflow has ended".into());
            let message = format!("not connected to a dora dataflow: {reason}");
            error(StatusCode::SERVICE_UNAVAILABLE, &message)
        }
        Some(Ok(active)) => Json(active).into_response(),
        Some(Err(StartError::AlreadyRecording)) => error(StatusCode::CONFLICT, "Already recording"),
        Some(Err(StartError::UnknownTopics(message))) => {
            error(StatusCode::UNPROCESSABLE_ENTITY, &message)
        }
        Some(Err(StartError::Failed(message))) => {
            error(StatusCode::INTERNAL_SERVER_ERROR, &message)
        }
    }
}

async fn stop_recording(AxumState(api): AxumState<Api>) -> Response {
    match stop(&api).await {
        Some(Some(finished)) => Json(finished).into_response(),
        _ => error(StatusCode::CONFLICT, "Not currently recording"),
    }
}

async fn stop(api: &Api) -> Option<Option<crate::state::FinishedRecording>> {
    let (reply, answer) = oneshot::channel();
    send(api, Command::Stop { reply }, answer).await
}

/// Passes a command to the robot thread; `None` when that is not connected.
async fn send<T>(api: &Api, command: Command, answer: oneshot::Receiver<T>) -> Option<T> {
    // Commands are only read while connected, so an answer could take long.
    api.shared.lock().topics.as_ref()?;
    api.commands.send(command).ok()?;
    answer.await.ok()
}

#[derive(Deserialize)]
struct MessageQuery {
    topic: String,
}

async fn next_message(
    AxumState(api): AxumState<Api>,
    Query(query): Query<MessageQuery>,
) -> Response {
    let Some(message) = api.shared.next_message(&query.topic) else {
        let message = format!("{} is not subscribed", query.topic);
        return error(StatusCode::NOT_FOUND, &message);
    };
    match timeout(MESSAGE_TIMEOUT, message).await {
        Ok(Ok(message)) => message.into_response(),
        _ => StatusCode::NO_CONTENT.into_response(),
    }
}

async fn events(
    AxumState(api): AxumState<Api>,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let stream = stream::unfold(api.events.subscribe(), |mut receiver| async {
        loop {
            match receiver.recv().await {
                Ok(event) => return Some((Ok(Event::default().data(event)), receiver)),
                Err(broadcast::error::RecvError::Lagged(_)) => {}
                Err(broadcast::error::RecvError::Closed) => return None,
            }
        }
    });
    Sse::new(stream).keep_alive(KeepAlive::default())
}

fn error(code: StatusCode, message: &str) -> Response {
    (code, Json(json!({ "detail": message }))).into_response()
}

fn is_directory_name(id: &str) -> bool {
    let mut components = Path::new(id).components();
    matches!(components.next(), Some(Component::Normal(name)) if name == id)
        && components.next().is_none()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_plain_names_are_accepted_as_recording_ids() {
        for id in ["20260101_120000", "pick & place_1", "..data"] {
            assert!(is_directory_name(id), "{id}");
        }
        for id in ["", ".", "..", "a/b", "/a", "a/", "../a"] {
            assert!(!is_directory_name(id), "{id}");
        }
    }
}
