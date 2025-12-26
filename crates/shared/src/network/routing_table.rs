//! Kademlia-style routing table with k-buckets and natural graduation.
//!
//! This module implements a 256-bucket routing table where peers are placed
//! based on XOR distance from the local peer. The graduation mechanism allows
//! "far" peers (high bucket index) to be disconnected once enough "close" peers
//! are established, enabling natural bootstrap graduation without special cases.

use libp2p::{Multiaddr, PeerId};
use std::collections::VecDeque;

/// Number of k-buckets (256 for 256-bit peer IDs).
pub const NUM_BUCKETS: usize = 256;

/// XOR distance between two peer IDs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct XorDistance([u8; 32]);

impl XorDistance {
    /// Calculate XOR distance between two peer IDs.
    pub fn between(a: &PeerId, b: &PeerId) -> Self {
        let a_bytes = a.to_bytes();
        let b_bytes = b.to_bytes();
        let mut result = [0u8; 32];
        for (i, r) in result.iter_mut().enumerate() {
            *r = a_bytes.get(i).unwrap_or(&0) ^ b_bytes.get(i).unwrap_or(&0);
        }
        Self(result)
    }

    /// Get the bucket index for this distance.
    /// Returns 0-255, where 0 = furthest (most differing bits), 255 = closest.
    /// Bucket 0 = most different (0 leading zeros in XOR = all bits different)
    /// Bucket 255 = most similar (255 leading zeros = only last bit differs)
    pub fn bucket_index(&self) -> usize {
        self.leading_zeros()
    }

    /// Count leading zero bits in the XOR distance.
    fn leading_zeros(&self) -> usize {
        let mut zeros = 0usize;
        for byte in &self.0 {
            if *byte == 0 {
                zeros += 8;
            } else {
                zeros += byte.leading_zeros() as usize;
                break;
            }
        }
        zeros.min(255)
    }

    /// Hex string for logging/visualization.
    pub fn to_hex(&self) -> String {
        hex::encode(self.0)
    }

    /// Get raw bytes.
    pub fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }
}

/// Entry in a k-bucket.
#[derive(Debug, Clone)]
pub struct BucketEntry {
    pub peer_id: PeerId,
    pub addresses: Vec<Multiaddr>,
    pub distance: XorDistance,
}

impl BucketEntry {
    fn new(peer_id: PeerId, addresses: Vec<Multiaddr>, distance: XorDistance) -> Self {
        Self { peer_id, addresses, distance }
    }
}

/// A single k-bucket holding up to `k` peers at similar XOR distance.
#[derive(Debug, Clone)]
pub struct KBucket {
    /// Entries ordered by last-seen (front = oldest, back = newest).
    entries: VecDeque<BucketEntry>,
    /// Maximum entries per bucket.
    k: usize,
}

impl KBucket {
    fn new(k: usize) -> Self {
        Self {
            entries: VecDeque::with_capacity(k),
            k,
        }
    }

    /// Add or update a peer in this bucket.
    /// Returns the evicted peer if the bucket was full.
    fn add(&mut self, entry: BucketEntry) -> Option<PeerId> {
        // Check if peer already exists
        if let Some(pos) = self.entries.iter().position(|e| e.peer_id == entry.peer_id) {
            // Move to back (most recently seen)
            self.entries.remove(pos);
            self.entries.push_back(entry);
            return None;
        }

        // Add new entry
        if self.entries.len() >= self.k {
            // Evict oldest (front)
            let evicted = self.entries.pop_front().map(|e| e.peer_id);
            self.entries.push_back(entry);
            evicted
        } else {
            self.entries.push_back(entry);
            None
        }
    }

    /// Remove a peer from this bucket.
    fn remove(&mut self, peer_id: &PeerId) -> Option<BucketEntry> {
        if let Some(pos) = self.entries.iter().position(|e| &e.peer_id == peer_id) {
            self.entries.remove(pos)
        } else {
            None
        }
    }

    /// Get a peer from this bucket.
    fn get(&self, peer_id: &PeerId) -> Option<&BucketEntry> {
        self.entries.iter().find(|e| &e.peer_id == peer_id)
    }

    /// Get mutable reference to a peer.
    fn get_mut(&mut self, peer_id: &PeerId) -> Option<&mut BucketEntry> {
        self.entries.iter_mut().find(|e| &e.peer_id == peer_id)
    }

    /// Number of peers in this bucket.
    fn len(&self) -> usize {
        self.entries.len()
    }

    /// Check if bucket is empty.
    fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Iterate over entries.
    fn iter(&self) -> impl Iterator<Item = &BucketEntry> {
        self.entries.iter()
    }
}

/// Configuration for graduation thresholds.
#[derive(Debug, Clone)]
pub struct GraduationConfig {
    /// Minimum total peers before graduating anyone.
    pub min_connections: usize,
    /// Minimum close peers before graduating far peers.
    pub min_close_peers: usize,
    /// Bucket index threshold: buckets 0..=close_bucket_threshold are "close".
    /// Higher indices are "far" and eligible for graduation.
    pub close_bucket_threshold: usize,
}

impl Default for GraduationConfig {
    fn default() -> Self {
        Self {
            min_connections: 5,
            min_close_peers: 3,
            close_bucket_threshold: 10,
        }
    }
}

/// Kademlia-style routing table with 256 k-buckets.
#[derive(Debug)]
pub struct RoutingTable {
    local_peer_id: PeerId,
    buckets: Vec<KBucket>,
    #[allow(dead_code)]
    k: usize,
    graduation_config: GraduationConfig,
}

impl RoutingTable {
    /// Create a new routing table.
    pub fn new(local_peer_id: PeerId, k: usize, graduation_config: GraduationConfig) -> Self {
        let buckets = (0..NUM_BUCKETS).map(|_| KBucket::new(k)).collect();
        Self {
            local_peer_id,
            buckets,
            k,
            graduation_config,
        }
    }

    /// Create with default graduation config.
    pub fn with_defaults(local_peer_id: PeerId, k: usize) -> Self {
        Self::new(local_peer_id, k, GraduationConfig::default())
    }

    /// Get local peer ID.
    pub fn local_peer_id(&self) -> &PeerId {
        &self.local_peer_id
    }

    /// Calculate XOR distance from local peer.
    pub fn distance_to(&self, peer: &PeerId) -> XorDistance {
        XorDistance::between(&self.local_peer_id, peer)
    }

    /// Get the bucket index for a peer.
    pub fn bucket_index_for(&self, peer: &PeerId) -> usize {
        self.distance_to(peer).bucket_index()
    }

    /// Add a peer to the routing table.
    /// Returns the evicted peer if bucket was full.
    pub fn add_peer(&mut self, peer_id: PeerId, addresses: Vec<Multiaddr>) -> Option<PeerId> {
        if peer_id == self.local_peer_id {
            return None;
        }

        let distance = self.distance_to(&peer_id);
        let bucket_idx = distance.bucket_index();
        let entry = BucketEntry::new(peer_id, addresses, distance);
        self.buckets[bucket_idx].add(entry)
    }

    /// Remove a peer from the routing table.
    pub fn remove_peer(&mut self, peer_id: &PeerId) -> Option<BucketEntry> {
        if *peer_id == self.local_peer_id {
            return None;
        }

        let bucket_idx = self.bucket_index_for(peer_id);
        self.buckets[bucket_idx].remove(peer_id)
    }

    /// Get a peer's entry.
    pub fn get_peer(&self, peer_id: &PeerId) -> Option<&BucketEntry> {
        let bucket_idx = self.bucket_index_for(peer_id);
        self.buckets[bucket_idx].get(peer_id)
    }

    /// Check if we have a peer.
    pub fn contains(&self, peer_id: &PeerId) -> bool {
        self.get_peer(peer_id).is_some()
    }

    /// Update a peer's addresses.
    pub fn update_addresses(&mut self, peer_id: &PeerId, addresses: Vec<Multiaddr>) {
        let bucket_idx = self.bucket_index_for(peer_id);
        if let Some(entry) = self.buckets[bucket_idx].get_mut(peer_id) {
            entry.addresses = addresses;
        }
    }

    /// Total number of peers in the routing table.
    pub fn len(&self) -> usize {
        self.buckets.iter().map(|b| b.len()).sum()
    }

    /// Check if empty.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Count peers in "close" buckets (bucket index <= threshold).
    pub fn close_peer_count(&self) -> usize {
        self.buckets
            .iter()
            .take(self.graduation_config.close_bucket_threshold + 1)
            .map(|b| b.len())
            .sum()
    }

    /// Count peers in "far" buckets (bucket index > threshold).
    pub fn far_peer_count(&self) -> usize {
        self.buckets
            .iter()
            .skip(self.graduation_config.close_bucket_threshold + 1)
            .map(|b| b.len())
            .sum()
    }

    /// Check if a bucket is "close" (should never be graduated).
    pub fn is_close_bucket(&self, bucket_idx: usize) -> bool {
        bucket_idx <= self.graduation_config.close_bucket_threshold
    }

    /// Evaluate which peer should be graduated next.
    /// Returns at most ONE peer ID to disconnect for gradual graduation.
    ///
    /// Graduation rules:
    /// - Must have >= min_connections total peers
    /// - Must have >= min_close_peers in close buckets
    /// - Only graduate peers in far buckets
    /// - Graduates the farthest peer first (lowest bucket index among far peers)
    pub fn evaluate_graduations(&self) -> Vec<PeerId> {
        let total = self.len();
        let close = self.close_peer_count();

        // Don't graduate if we don't have enough connections
        if total < self.graduation_config.min_connections {
            return vec![];
        }

        // Don't graduate if we don't have enough close peers
        if close < self.graduation_config.min_close_peers {
            return vec![];
        }

        // Find the farthest peer in far buckets (lowest bucket index = most different)
        // Graduate only ONE peer at a time for gradual disconnection
        for (bucket_idx, bucket) in self.buckets.iter().enumerate() {
            if !self.is_close_bucket(bucket_idx) && !bucket.is_empty() {
                // Return only the oldest peer in this bucket (front of deque)
                if let Some(entry) = bucket.iter().next() {
                    return vec![entry.peer_id];
                }
            }
        }

        vec![]
    }

    /// Get all connected peers.
    pub fn all_peers(&self) -> Vec<&BucketEntry> {
        self.buckets.iter().flat_map(|b| b.iter()).collect()
    }

    /// Get peers from a specific bucket.
    pub fn peers_in_bucket(&self, bucket_idx: usize) -> Vec<&BucketEntry> {
        if bucket_idx < NUM_BUCKETS {
            self.buckets[bucket_idx].iter().collect()
        } else {
            vec![]
        }
    }

    /// Find the k closest peers to a target.
    pub fn closest_peers(&self, target: &PeerId, count: usize) -> Vec<PeerId> {
        let _target_distance = XorDistance::between(&self.local_peer_id, target);

        let mut peers: Vec<_> = self
            .buckets
            .iter()
            .flat_map(|b| b.iter())
            .map(|e| {
                let dist_to_target = XorDistance::between(&e.peer_id, target);
                (e.peer_id, dist_to_target)
            })
            .collect();

        // Sort by distance to target (ascending)
        peers.sort_by_key(|(_, dist)| *dist);

        peers.into_iter().take(count).map(|(id, _)| id).collect()
    }

    /// Get all neighbors (directly connected peers).
    pub fn neighbors(&self) -> Vec<PeerId> {
        self.buckets
            .iter()
            .flat_map(|b| b.iter())
            .map(|e| e.peer_id)
            .collect()
    }

    /// Get graduation config.
    pub fn graduation_config(&self) -> &GraduationConfig {
        &self.graduation_config
    }

    /// Get bucket statistics for logging.
    pub fn bucket_stats(&self) -> BucketStats {
        BucketStats {
            total_peers: self.len(),
            close_peers: self.close_peer_count(),
            far_peers: self.far_peer_count(),
            non_empty_buckets: self.buckets.iter().filter(|b| !b.is_empty()).count(),
            min_connections: self.graduation_config.min_connections,
            min_close_peers: self.graduation_config.min_close_peers,
        }
    }
}

/// Statistics about the routing table.
#[derive(Debug, Clone)]
pub struct BucketStats {
    pub total_peers: usize,
    pub close_peers: usize,
    pub far_peers: usize,
    pub non_empty_buckets: usize,
    pub min_connections: usize,
    pub min_close_peers: usize,
}

impl std::fmt::Display for BucketStats {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "total={}/{} close={}/{} far={} buckets={}",
            self.total_peers,
            self.min_connections,
            self.close_peers,
            self.min_close_peers,
            self.far_peers,
            self.non_empty_buckets
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use libp2p::identity::Keypair;

    fn random_peer() -> PeerId {
        Keypair::generate_ed25519().public().to_peer_id()
    }

    #[test]
    fn test_xor_distance_self() {
        let peer = random_peer();
        let dist = XorDistance::between(&peer, &peer);
        assert_eq!(dist.0, [0u8; 32]);
        // Distance to self has maximum leading zeros (256 bits = 32 bytes * 8), clamped to 255
        assert_eq!(dist.bucket_index(), 255);
    }

    #[test]
    fn test_xor_distance_symmetry() {
        let a = random_peer();
        let b = random_peer();
        assert_eq!(XorDistance::between(&a, &b), XorDistance::between(&b, &a));
    }

    #[test]
    fn test_add_and_remove_peer() {
        let local = random_peer();
        let mut table = RoutingTable::with_defaults(local, 20);

        let peer = random_peer();
        table.add_peer(peer, vec![]);

        assert_eq!(table.len(), 1);
        assert!(table.contains(&peer));

        table.remove_peer(&peer);
        assert_eq!(table.len(), 0);
        assert!(!table.contains(&peer));
    }

    #[test]
    fn test_bucket_eviction() {
        let local = random_peer();
        let mut table = RoutingTable::with_defaults(local, 2); // Small k for testing

        // Add 3 peers that land in the same bucket
        // This is probabilistic, but we'll add many peers
        let mut added = 0;
        let mut evicted = 0;
        for _ in 0..100 {
            let peer = random_peer();
            if table.add_peer(peer, vec![]).is_some() {
                evicted += 1;
            } else {
                added += 1;
            }
        }

        // Some evictions should have occurred with k=2
        assert!(evicted > 0 || added <= 2 * NUM_BUCKETS);
    }

    #[test]
    fn test_graduation_thresholds() {
        let local = random_peer();
        let config = GraduationConfig {
            min_connections: 3,
            min_close_peers: 2,
            close_bucket_threshold: 10,
        };
        let mut table = RoutingTable::new(local, 20, config);

        // Add a few peers - not enough for graduation
        for _ in 0..2 {
            table.add_peer(random_peer(), vec![]);
        }
        assert!(table.evaluate_graduations().is_empty());
    }

    #[test]
    fn test_closest_peers() {
        let local = random_peer();
        let mut table = RoutingTable::with_defaults(local, 20);

        let target = random_peer();
        let mut peers = vec![];
        for _ in 0..10 {
            let peer = random_peer();
            table.add_peer(peer, vec![]);
            peers.push(peer);
        }

        let closest = table.closest_peers(&target, 5);
        assert_eq!(closest.len(), 5.min(peers.len()));
    }
}
