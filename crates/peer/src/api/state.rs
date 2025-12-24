//! Shared application state for API handlers.

use chrono::{DateTime, Utc};
use libp2p::{Multiaddr, PeerId};
use serde::Serialize;
use shared::network::{PeerManager, VisualizationEvent};
use std::{collections::VecDeque, sync::Arc};
use tokio::sync::{mpsc, RwLock};

const MAX_EVENTS: usize = 1000;

#[derive(Debug, Clone, Serialize)]
pub struct PeerState {
    pub peer_id: String,
    pub addresses: Vec<String>,
    pub xor_distance: String,
    pub connected_at: DateTime<Utc>,
}

#[derive(Debug, Default)]
pub struct EventLog(VecDeque<VisualizationEvent>);

impl EventLog {
    pub fn push(&mut self, event: VisualizationEvent) {
        if self.0.len() >= MAX_EVENTS { self.0.pop_front(); }
        self.0.push_back(event);
    }

    pub fn events_since(&self, since: Option<DateTime<Utc>>) -> Vec<&VisualizationEvent> {
        self.0.iter().filter(|e| since.is_none_or(|ts| e.timestamp() > ts)).collect()
    }

    pub fn clear(&mut self) { self.0.clear(); }
}

#[derive(Debug)]
pub enum SwarmCommand {
    Publish(Vec<u8>),
    Dial(Multiaddr),
    SendRoutedMessage { destination: PeerId, payload: Vec<u8> },
}

#[derive(Clone)]
pub struct AppState {
    pub local_peer_id: PeerId,
    pub listen_addrs: Arc<RwLock<Vec<Multiaddr>>>,
    pub peer_manager: Arc<RwLock<PeerManager>>,
    pub event_log: Arc<RwLock<EventLog>>,
    pub command_tx: mpsc::Sender<SwarmCommand>,
    pub topic: String,
}

impl AppState {
    pub fn new(local_peer_id: PeerId, peer_manager: PeerManager, command_tx: mpsc::Sender<SwarmCommand>, topic: String) -> Self {
        Self {
            local_peer_id,
            listen_addrs: Arc::default(),
            peer_manager: Arc::new(RwLock::new(peer_manager)),
            event_log: Arc::default(),
            command_tx,
            topic,
        }
    }

    pub async fn log_event(&self, event: VisualizationEvent) {
        event.emit();
        self.event_log.write().await.push(event);
    }
}
