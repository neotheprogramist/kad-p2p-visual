//! API route handlers.

use axum::{
    extract::{Query, State},
    http::StatusCode,
    routing::{get, post},
    Json, Router,
};
use chrono::{DateTime, Utc};
use serde::Deserialize;
use tower_http::trace::TraceLayer;

use super::{state::SwarmCommand, ApiError, AppState};
use shared::network::messages::MAX_PAYLOAD_SIZE;

pub fn create_router(state: AppState) -> Router {
    Router::new()
        .route("/healthz", get(|| async { Json(serde_json::json!({"status": "ok"})) }))
        .route("/info", get(info))
        .route("/peers", get(peers))
        .route("/events", get(events))
        .route("/topology", get(topology))
        .route("/publish", post(publish))
        .route("/dial", post(dial))
        .route("/send", post(send_message))
        .with_state(state)
        .layer(TraceLayer::new_for_http())
}

#[derive(Deserialize)]
struct EventsQuery { since: Option<DateTime<Utc>>, clear: Option<bool> }

#[derive(Deserialize)]
struct PublishRequest { message: String }

#[derive(Deserialize)]
struct DialRequest { addr: String }

#[derive(Deserialize)]
struct SendMessageRequest { destination: String, message: String }

async fn info(State(s): State<AppState>) -> Json<serde_json::Value> {
    Json(serde_json::json!({
        "peer_id": s.local_peer_id.to_string(),
        "listen_addrs": s.listen_addrs.read().await.iter().map(|a| a.to_string()).collect::<Vec<_>>(),
        "peer_count": s.peer_count().await,
        "topic": s.topic,
    }))
}

async fn peers(State(s): State<AppState>) -> Json<serde_json::Value> {
    let peers = s.get_peers().await;
    Json(serde_json::json!({"count": peers.len(), "peers": peers}))
}

async fn events(State(s): State<AppState>, Query(q): Query<EventsQuery>) -> Json<serde_json::Value> {
    let events: Vec<_> = s.events_since(q.since).await.into_iter()
        .filter_map(|e| serde_json::to_value(e).ok()).collect();
    if q.clear.unwrap_or(false) { s.clear_events().await; }
    Json(serde_json::json!({"count": events.len(), "events": events}))
}

async fn topology(State(s): State<AppState>) -> Json<serde_json::Value> {
    Json(serde_json::json!({
        "local_peer_id": s.local_peer_id.to_string(),
        "listen_addrs": s.listen_addrs.read().await.iter().map(|a| a.to_string()).collect::<Vec<_>>(),
        "peer_count": s.peer_count().await,
        "peers": s.get_peers().await,
        "topic": s.topic,
    }))
}

async fn publish(State(s): State<AppState>, Json(r): Json<PublishRequest>) -> Result<StatusCode, ApiError> {
    s.command_tx.send(SwarmCommand::Publish(r.message.into_bytes())).await
        .map_err(|e| ApiError::Internal(e.to_string()))?;
    Ok(StatusCode::ACCEPTED)
}

async fn dial(State(s): State<AppState>, Json(r): Json<DialRequest>) -> Result<StatusCode, ApiError> {
    let addr = r.addr.parse().map_err(|e| ApiError::BadRequest(format!("invalid multiaddr: {e}")))?;
    s.command_tx.send(SwarmCommand::Dial(addr)).await.map_err(|e| ApiError::Internal(e.to_string()))?;
    Ok(StatusCode::ACCEPTED)
}

async fn send_message(State(s): State<AppState>, Json(r): Json<SendMessageRequest>) -> Result<StatusCode, ApiError> {
    if r.message.len() > MAX_PAYLOAD_SIZE {
        return Err(ApiError::BadRequest(format!("message too large: {} > {MAX_PAYLOAD_SIZE}", r.message.len())));
    }
    let dest = r.destination.parse().map_err(|e| ApiError::BadRequest(format!("invalid peer id: {e}")))?;
    s.command_tx.send(SwarmCommand::SendRoutedMessage { destination: dest, payload: r.message.into_bytes() })
        .await.map_err(|e| ApiError::Internal(e.to_string()))?;
    Ok(StatusCode::ACCEPTED)
}
