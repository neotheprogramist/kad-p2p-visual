//! Visualization events emitted as JSON for log parsing.

use chrono::{DateTime, Utc};
use serde::Serialize;

/// Events emitted as single-line JSON for visualization tools.
#[derive(Debug, Clone, Serialize)]
#[serde(tag = "event_type", rename_all = "snake_case")]
pub enum VisualizationEvent {
    NodeStart { timestamp: DateTime<Utc>, peer_id: String, listen_addrs: Vec<String> },
    PeerConnected { timestamp: DateTime<Utc>, peer_id: String, addr: String, xor_distance: String, total_peers: usize },
    PeerDisconnected { timestamp: DateTime<Utc>, peer_id: String, reason: Option<String>, total_peers: usize },
    KademliaRoutingUpdated { timestamp: DateTime<Utc>, peer_id: String, is_new_peer: bool, bucket_index: u32, addresses: Vec<String> },
    GossipsubMessage { timestamp: DateTime<Utc>, topic: String, source: Option<String>, message_id: String, data_size: usize },
    PeerPruned { timestamp: DateTime<Utc>, peer_id: String, reason: String, xor_distance: String },
    NatStatusChanged { timestamp: DateTime<Utc>, old_status: String, new_status: String },
    RelayReservation { timestamp: DateTime<Utc>, relay_peer_id: String },
    DirectConnectionUpgrade { timestamp: DateTime<Utc>, peer_id: String },
}

impl VisualizationEvent {
    pub fn emit(&self) {
        tracing::info!(target: "visualization", "{}", serde_json::to_string(self).unwrap_or_default());
    }

    /// Get the timestamp from any event variant.
    pub fn timestamp(&self) -> DateTime<Utc> {
        match self {
            Self::NodeStart { timestamp, .. }
            | Self::PeerConnected { timestamp, .. }
            | Self::PeerDisconnected { timestamp, .. }
            | Self::KademliaRoutingUpdated { timestamp, .. }
            | Self::GossipsubMessage { timestamp, .. }
            | Self::PeerPruned { timestamp, .. }
            | Self::NatStatusChanged { timestamp, .. }
            | Self::RelayReservation { timestamp, .. }
            | Self::DirectConnectionUpgrade { timestamp, .. } => *timestamp,
        }
    }

    pub fn node_start(peer_id: &str, addrs: Vec<String>) -> Self {
        Self::NodeStart { timestamp: Utc::now(), peer_id: peer_id.into(), listen_addrs: addrs }
    }

    pub fn peer_connected(peer_id: &str, addr: &str, xor_distance: &str, total: usize) -> Self {
        Self::PeerConnected { timestamp: Utc::now(), peer_id: peer_id.into(), addr: addr.into(), xor_distance: xor_distance.into(), total_peers: total }
    }

    pub fn peer_disconnected(peer_id: &str, reason: Option<String>, total: usize) -> Self {
        Self::PeerDisconnected { timestamp: Utc::now(), peer_id: peer_id.into(), reason, total_peers: total }
    }

    pub fn kademlia_updated(peer_id: &str, is_new: bool, bucket: u32, addrs: Vec<String>) -> Self {
        Self::KademliaRoutingUpdated { timestamp: Utc::now(), peer_id: peer_id.into(), is_new_peer: is_new, bucket_index: bucket, addresses: addrs }
    }

    pub fn gossipsub_message(topic: &str, source: Option<String>, msg_id: &str, size: usize) -> Self {
        Self::GossipsubMessage { timestamp: Utc::now(), topic: topic.into(), source, message_id: msg_id.into(), data_size: size }
    }

    pub fn peer_pruned(peer_id: &str, reason: &str, xor_distance: &str) -> Self {
        Self::PeerPruned { timestamp: Utc::now(), peer_id: peer_id.into(), reason: reason.into(), xor_distance: xor_distance.into() }
    }

    pub fn nat_changed(old: &str, new: &str) -> Self {
        Self::NatStatusChanged { timestamp: Utc::now(), old_status: old.into(), new_status: new.into() }
    }

    pub fn relay_reservation(relay_id: &str) -> Self {
        Self::RelayReservation { timestamp: Utc::now(), relay_peer_id: relay_id.into() }
    }

    pub fn direct_upgrade(peer_id: &str) -> Self {
        Self::DirectConnectionUpgrade { timestamp: Utc::now(), peer_id: peer_id.into() }
    }
}
