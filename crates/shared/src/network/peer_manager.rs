//! Peer manager for tracking connected peers and XOR distances.

use chrono::{DateTime, Utc};
use libp2p::{Multiaddr, PeerId};
use std::collections::HashMap;

/// XOR distance between two peer IDs (256-bit).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct XorDistance(pub [u8; 32]);

impl XorDistance {
    /// Calculate XOR distance between two peer IDs.
    pub fn between(a: &PeerId, b: &PeerId) -> Self {
        let (a_bytes, b_bytes) = (a.to_bytes(), b.to_bytes());
        let mut result = [0u8; 32];
        for (i, r) in result.iter_mut().enumerate() {
            *r = a_bytes.get(i).unwrap_or(&0) ^ b_bytes.get(i).unwrap_or(&0);
        }
        Self(result)
    }

    /// K-bucket index (256 - leading zeros). Higher = closer.
    pub fn bucket_index(&self) -> u32 {
        let zeros: u32 = self.0.iter().map(|b| b.leading_zeros()).take_while(|&z| z == 8).sum();
        let partial = self.0.get(zeros as usize / 8).map(|b| b.leading_zeros()).unwrap_or(0);
        256 - zeros - partial % 8
    }

    /// Hex string for visualization.
    pub fn to_hex(&self) -> String {
        hex::encode(self.0)
    }
}

/// Connected peer information.
#[derive(Debug, Clone)]
pub struct PeerInfo {
    pub distance: XorDistance,
    pub connected_at: DateTime<Utc>,
    pub addresses: Vec<Multiaddr>,
}

/// Manages connected peers with K-closest filtering.
#[derive(Debug)]
pub struct PeerManager {
    local_peer_id: PeerId,
    k_closest: usize,
    peers: HashMap<PeerId, PeerInfo>,
}

impl PeerManager {
    pub fn new(local_peer_id: PeerId, k_closest: usize) -> Self {
        Self { local_peer_id, k_closest, peers: HashMap::new() }
    }

    pub fn distance_from_local(&self, peer_id: &PeerId) -> XorDistance {
        XorDistance::between(&self.local_peer_id, peer_id)
    }

    /// Add peer, returns true if within K closest.
    pub fn add_peer(&mut self, peer_id: PeerId, addresses: Vec<Multiaddr>) -> bool {
        let distance = self.distance_from_local(&peer_id);
        self.peers.insert(peer_id, PeerInfo {
            distance,
            connected_at: Utc::now(),
            addresses,
        });
        self.peers.len() <= self.k_closest
            || self.peers.values().filter(|p| p.distance < distance).count() < self.k_closest
    }

    pub fn remove_peer(&mut self, peer_id: &PeerId) -> Option<PeerInfo> {
        self.peers.remove(peer_id)
    }

    pub fn get_peer(&self, peer_id: &PeerId) -> Option<&PeerInfo> {
        self.peers.get(peer_id)
    }

    pub fn peer_count(&self) -> usize {
        self.peers.len()
    }

    /// Get peers beyond K closest (furthest first).
    pub fn get_peers_to_prune(&self) -> Vec<PeerId> {
        if self.peers.len() <= self.k_closest {
            return vec![];
        }
        let mut sorted: Vec<_> = self.peers.iter().map(|(id, info)| (*id, info.distance)).collect();
        sorted.sort_by_key(|(_, d)| *d);
        sorted.into_iter().skip(self.k_closest).map(|(id, _)| id).collect()
    }

    pub fn update_addresses(&mut self, peer_id: &PeerId, addresses: Vec<Multiaddr>) {
        if let Some(info) = self.peers.get_mut(peer_id) {
            info.addresses = addresses;
        }
    }

    /// Iterate over all connected peers.
    pub fn iter_peers(&self) -> impl Iterator<Item = (&PeerId, &PeerInfo)> {
        self.peers.iter()
    }

    /// Get local peer ID.
    pub fn local_peer_id(&self) -> &PeerId {
        &self.local_peer_id
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use libp2p::identity::Keypair;

    fn random_peer_id() -> PeerId {
        Keypair::generate_ed25519().public().to_peer_id()
    }

    #[test]
    fn test_add_and_remove_peer() {
        let mut mgr = PeerManager::new(random_peer_id(), 20);
        let peer = random_peer_id();
        assert!(mgr.add_peer(peer, vec![]));
        assert_eq!(mgr.peer_count(), 1);
        mgr.remove_peer(&peer);
        assert_eq!(mgr.peer_count(), 0);
    }

    #[test]
    fn test_k_closest_pruning() {
        let mut mgr = PeerManager::new(random_peer_id(), 3);
        for _ in 0..5 {
            mgr.add_peer(random_peer_id(), vec![]);
        }
        assert_eq!(mgr.get_peers_to_prune().len(), 2);
    }

    #[test]
    fn test_xor_distance_symmetry() {
        let (a, b) = (random_peer_id(), random_peer_id());
        assert_eq!(XorDistance::between(&a, &b), XorDistance::between(&b, &a));
    }

    #[test]
    fn test_distance_to_self_is_zero() {
        let peer = random_peer_id();
        assert_eq!(XorDistance::between(&peer, &peer).0, [0u8; 32]);
    }
}
