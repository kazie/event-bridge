//! The routes, and serving them until the bridge is told to stop.

use std::io;
use std::sync::atomic::Ordering;
use std::time::Duration;

use axum::extract::{DefaultBodyLimit, State, WebSocketUpgrade};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::serve::ListenerExt;
use axum::{Json, Router};
use serde::Serialize;
use tokio::net::TcpListener;

use crate::App;
use crate::connection;
use crate::protocol::{self, ClientFrame, FrameError, ServerFrame};
use crate::store::Saver;

/// The library's default, 128 KiB for every connection, is made for a few busy ones.
const READ_BUFFER_BYTES: usize = 8 * 1024;

/// How long connections get to end at shutdown. Short: the port is already closed, and clients that were told to go
/// are trying to come back.
const SHUTDOWN_WAIT: Duration = Duration::from_secs(1);

/// Answers requests until `app.stop` is cancelled, then says goodbye to every client and saves the last states.
pub async fn serve(listener: TcpListener, app: App) -> io::Result<()> {
    // Before the first client is let in, which then finds its room as it was. The listener keeps them waiting.
    let saver = Saver::start(&app);
    let result = answer(listener, app).await;
    saver.finish();
    result
}

async fn answer(listener: TcpListener, app: App) -> io::Result<()> {
    // Without this, small messages such as buzzes may be held back to be sent together.
    let listener = listener.tap_io(|stream| {
        if let Err(error) = stream.set_nodelay(true) {
            tracing::warn!("setting TCP_NODELAY: {error}");
        }
    });
    let server = axum::serve(listener, router(app.clone())).with_graceful_shutdown(app.stop.clone().cancelled_owned());
    let finish = async {
        server.await?;
        app.connections.close();
        app.connections.wait().await;
        Ok(())
    };
    let deadline = async {
        app.stop.cancelled().await;
        tokio::time::sleep(SHUTDOWN_WAIT).await;
    };
    tokio::select! {
        result = finish => result,
        () = deadline => {
            let left = app.connections.len();
            tracing::info!(left, "cut the connections that didn't close in time");
            Ok(())
        }
    }
}

fn router(app: App) -> Router {
    let body_limit = DefaultBodyLimit::max(app.config.max_message_bytes.get());
    Router::new()
        .route("/ws", get(websocket))
        .route("/publish", post(publish).layer(body_limit))
        .route("/health", get(health))
        .with_state(app)
}

async fn websocket(State(app): State<App>, upgrade: WebSocketUpgrade) -> Response {
    let limit = app.config.max_message_bytes.get();
    upgrade
        .max_message_size(limit)
        .max_frame_size(limit)
        .read_buffer_size(READ_BUFFER_BYTES)
        .on_upgrade(move |socket| connection::run(socket, app))
}

/// Publishing for services that don't keep a WebSocket open. The body is the same frame as over the WebSocket.
async fn publish(State(app): State<App>, body: String) -> Response {
    match protocol::parse(&body) {
        Ok(ClientFrame::Publish(message)) => match app.broker.publish(&message, None) {
            Ok(seq) => {
                (StatusCode::ACCEPTED, Json(ServerFrame::Published { topic: &message.topic, seq })).into_response()
            }
            Err(error) => (StatusCode::SERVICE_UNAVAILABLE, error.to_string()).into_response(),
        },
        Err(error @ FrameError::InvalidTopic) => (StatusCode::BAD_REQUEST, error.to_string()).into_response(),
        _ => (StatusCode::BAD_REQUEST, "Body must be a publish message").into_response(),
    }
}

#[derive(Serialize)]
struct Health {
    status: &'static str,
    version: &'static str,
    commit: String,
    connections: usize,
    topics: usize,
    states: usize,
    saving: bool,
}

async fn health(State(app): State<App>) -> Json<Health> {
    Json(Health {
        status: "ok",
        version: env!("CARGO_PKG_VERSION"),
        commit: app.config.commit.clone(),
        connections: app.connections.len(),
        topics: app.broker.active_topics(),
        states: app.broker.states(),
        saving: app.saving.load(Ordering::Relaxed),
    })
}
