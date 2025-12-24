//! API route handlers.

use axum::{extract::{Query, State}, http::StatusCode, routing::{get, post}, Json, Router};
use chrono::{DateTime, Utc};
use serde::Deserialize;
use tower_http::trace::TraceLayer;

use super::{state::SwarmCommand, ApiError, AppState, PeerState};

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
struct SendMessageRequest {
    destination: String,
    message: String,
}

fn collect_peers(pm: &shared::network::PeerManager) -> Vec<PeerState> {
    pm.iter_peers().map(|(id, info)| PeerState {
        peer_id: id.to_string(),
        addresses: info.addresses.iter().map(|a| a.to_string()).collect(),
        xor_distance: info.distance.to_hex(),
        connected_at: info.connected_at,
    }).collect()
}

async fn info(State(s): State<AppState>) -> Json<serde_json::Value> {
    let addrs = s.listen_addrs.read().await;
    let pm = s.peer_manager.read().await;
    Json(serde_json::json!({
        "peer_id": s.local_peer_id.to_string(),
        "listen_addrs": addrs.iter().map(|a| a.to_string()).collect::<Vec<_>>(),
        "peer_count": pm.peer_count(),
        "topic": s.topic,
    }))
}

async fn peers(State(s): State<AppState>) -> Json<serde_json::Value> {
    let pm = s.peer_manager.read().await;
    let peers = collect_peers(&pm);
    Json(serde_json::json!({"count": peers.len(), "peers": peers}))
}

async fn events(State(s): State<AppState>, Query(q): Query<EventsQuery>) -> Json<serde_json::Value> {
    let mut log = s.event_log.write().await;
    let events: Vec<_> = log.events_since(q.since).iter().filter_map(|e| serde_json::to_value(e).ok()).collect();
    let count = events.len();
    if q.clear.unwrap_or(false) { log.clear(); }
    Json(serde_json::json!({"count": count, "events": events}))
}

async fn topology(State(s): State<AppState>) -> Json<serde_json::Value> {
    let addrs = s.listen_addrs.read().await;
    let pm = s.peer_manager.read().await;
    Json(serde_json::json!({
        "local_peer_id": s.local_peer_id.to_string(),
        "listen_addrs": addrs.iter().map(|a| a.to_string()).collect::<Vec<_>>(),
        "peer_count": pm.peer_count(),
        "peers": collect_peers(&pm),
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

const MAX_MESSAGE_SIZE: usize = 60000; // Match routed_message::MAX_PAYLOAD_SIZE

async fn send_message(State(s): State<AppState>, Json(r): Json<SendMessageRequest>) -> Result<StatusCode, ApiError> {
    if r.message.len() > MAX_MESSAGE_SIZE {
        return Err(ApiError::BadRequest(format!("message too large: {} bytes (max {})", r.message.len(), MAX_MESSAGE_SIZE)));
    }
    let destination = r.destination.parse()
        .map_err(|e| ApiError::BadRequest(format!("invalid peer id: {e}")))?;
    s.command_tx.send(SwarmCommand::SendRoutedMessage {
        destination,
        payload: r.message.into_bytes(),
    }).await.map_err(|e| ApiError::Internal(e.to_string()))?;
    Ok(StatusCode::ACCEPTED)
}
