//! Shared application state for API handlers.

use chrono::{DateTime, Utc};
use libp2p::{Multiaddr, PeerId};
use serde::Serialize;
use shared::network::{VisualizationEvent, XorDistance};
use std::{collections::HashMap, sync::Arc};
use tokio::sync::{mpsc, RwLock};

const MAX_EVENTS: usize = 1000;

/// Peer state for API responses.
#[derive(Debug, Clone, Serialize)]
pub struct PeerState {
    pub peer_id: String,
    pub addresses: Vec<String>,
    pub xor_distance: String,
    pub bucket_index: usize,
    pub connected_at: DateTime<Utc>,
}

/// Commands to send to the swarm task.
#[derive(Debug)]
pub enum SwarmCommand {
    Publish(Vec<u8>),
    Dial(Multiaddr),
    SendRoutedMessage { destination: PeerId, payload: Vec<u8> },
}

/// Shared application state.
#[derive(Clone)]
pub struct AppState {
    pub local_peer_id: PeerId,
    pub listen_addrs: Arc<RwLock<Vec<Multiaddr>>>,
    peers: Arc<RwLock<HashMap<PeerId, PeerState>>>,
    events: Arc<RwLock<Vec<VisualizationEvent>>>,
    pub command_tx: mpsc::Sender<SwarmCommand>,
    pub topic: String,
}

impl AppState {
    pub fn new(local_peer_id: PeerId, command_tx: mpsc::Sender<SwarmCommand>, topic: String) -> Self {
        Self {
            local_peer_id,
            listen_addrs: Arc::default(),
            peers: Arc::default(),
            events: Arc::default(),
            command_tx,
            topic,
        }
    }

    pub async fn add_peer(&self, peer_id: PeerId, addresses: Vec<Multiaddr>) {
        let dist = XorDistance::between(&self.local_peer_id, &peer_id);
        self.peers.write().await.insert(peer_id, PeerState {
            peer_id: peer_id.to_string(),
            addresses: addresses.iter().map(|a| a.to_string()).collect(),
            xor_distance: dist.to_hex(),
            bucket_index: dist.bucket_index(),
            connected_at: Utc::now(),
        });
    }

    pub async fn remove_peer(&self, peer_id: &PeerId) {
        self.peers.write().await.remove(peer_id);
    }

    pub async fn peer_count(&self) -> usize {
        self.peers.read().await.len()
    }

    pub async fn get_peers(&self) -> Vec<PeerState> {
        self.peers.read().await.values().cloned().collect()
    }

    pub async fn log_event(&self, event: VisualizationEvent) {
        event.emit();
        let mut events = self.events.write().await;
        if events.len() >= MAX_EVENTS {
            events.remove(0);
        }
        events.push(event);
    }

    pub async fn events_since(&self, since: Option<DateTime<Utc>>) -> Vec<VisualizationEvent> {
        self.events.read().await.iter()
            .filter(|e| since.is_none_or(|ts| e.timestamp() > ts))
            .cloned()
            .collect()
    }

    pub async fn clear_events(&self) {
        self.events.write().await.clear();
    }
}
