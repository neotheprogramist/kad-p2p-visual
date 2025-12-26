//! AODV route cache with precursor tracking.
//!
//! This module implements cached routes discovered via RREQ/RREP exchanges.
//! Each route entry tracks:
//! - The next hop toward the destination
//! - The full path (for debugging/visualization)
//! - Precursors: peers that use us as a next hop (for RERR propagation)

use libp2p::PeerId;
use std::collections::{HashMap, HashSet, VecDeque};
use std::time::{Duration, Instant};

use super::messages::RequestId;

/// Default timeout for pending messages (30 seconds).
pub const DEFAULT_PENDING_TIMEOUT: Duration = Duration::from_secs(30);

/// A cached route to a destination.
#[derive(Debug, Clone)]
pub struct RouteEntry {
    /// Next hop toward the destination.
    pub next_hop: PeerId,
    /// Number of hops to destination.
    pub hop_count: usize,
    /// Full path from us to destination (for debugging).
    pub path: Vec<PeerId>,
    /// Peers that forward through us to this destination.
    /// We need to notify them via RERR if the route breaks.
    pub precursors: HashSet<PeerId>,
}

impl RouteEntry {
    /// Create a new route entry.
    pub fn new(next_hop: PeerId, path: Vec<PeerId>) -> Self {
        Self {
            next_hop,
            hop_count: path.len().saturating_sub(1),
            path,
            precursors: HashSet::new(),
        }
    }

    /// Add a precursor (peer that forwards through us).
    pub fn add_precursor(&mut self, peer: PeerId) {
        self.precursors.insert(peer);
    }
}

/// Reverse route entry (for RREP to travel back).
#[derive(Debug, Clone)]
pub struct ReverseRoute {
    /// The peer that sent us the RREQ (our path back).
    pub next_hop: PeerId,
    /// Request ID this reverse route is for.
    pub request_id: RequestId,
}

/// Cache of discovered routes and pending operations.
#[derive(Debug)]
pub struct RouteCache {
    /// Active routes: destination -> route entry.
    routes: HashMap<PeerId, RouteEntry>,
    /// Reverse routes for RREP (origin -> reverse route).
    /// These are temporary and used while RREQ is in flight.
    reverse_routes: HashMap<PeerId, ReverseRoute>,
    /// Seen request IDs for deduplication: (origin, id) set.
    seen_requests: HashMap<(PeerId, RequestId), ()>,
    /// Order of seen requests for cleanup (FIFO).
    seen_order: VecDeque<(PeerId, RequestId)>,
    /// Maximum number of seen requests to track.
    max_seen: usize,
}

impl RouteCache {
    /// Create a new route cache.
    pub fn new(max_seen: usize) -> Self {
        Self {
            routes: HashMap::new(),
            reverse_routes: HashMap::new(),
            seen_requests: HashMap::new(),
            seen_order: VecDeque::new(),
            max_seen,
        }
    }

    /// Create with default settings.
    pub fn with_defaults() -> Self {
        Self::new(10000)
    }

    // --- Active Routes ---

    /// Get a route to a destination.
    pub fn get_route(&self, destination: &PeerId) -> Option<&RouteEntry> {
        self.routes.get(destination)
    }

    /// Check if we have a route to a destination.
    pub fn has_route(&self, destination: &PeerId) -> bool {
        self.routes.contains_key(destination)
    }

    /// Add or update a route to a destination.
    pub fn add_route(&mut self, destination: PeerId, next_hop: PeerId, path: Vec<PeerId>) {
        let entry = RouteEntry::new(next_hop, path);
        self.routes.insert(destination, entry);
    }

    /// Add a precursor to a route.
    pub fn add_precursor(&mut self, destination: &PeerId, precursor: PeerId) {
        if let Some(entry) = self.routes.get_mut(destination) {
            entry.add_precursor(precursor);
        }
    }

    /// Invalidate a route.
    pub fn invalidate_route(&mut self, destination: &PeerId) -> Option<RouteEntry> {
        self.routes.remove(destination)
    }

    /// Find all routes using a specific peer as next_hop.
    /// Returns (destination, precursors) for each affected route.
    pub fn routes_via(&self, next_hop: &PeerId) -> Vec<(PeerId, HashSet<PeerId>)> {
        self.routes
            .iter()
            .filter(|(_, entry)| &entry.next_hop == next_hop)
            .map(|(dest, entry)| (*dest, entry.precursors.clone()))
            .collect()
    }

    /// Invalidate all routes using a specific next_hop.
    /// Returns the destinations that were invalidated.
    pub fn invalidate_routes_via(&mut self, next_hop: &PeerId) -> Vec<PeerId> {
        let affected: Vec<_> = self
            .routes
            .iter()
            .filter(|(_, entry)| &entry.next_hop == next_hop)
            .map(|(dest, _)| *dest)
            .collect();

        for dest in &affected {
            self.routes.remove(dest);
        }

        affected
    }

    /// Get all destinations with cached routes.
    pub fn all_destinations(&self) -> Vec<PeerId> {
        self.routes.keys().copied().collect()
    }

    // --- Reverse Routes ---

    /// Add a reverse route for RREP to follow back.
    pub fn add_reverse_route(&mut self, origin: PeerId, next_hop: PeerId, request_id: RequestId) {
        self.reverse_routes.insert(
            origin,
            ReverseRoute {
                next_hop,
                request_id,
            },
        );
    }

    /// Get reverse route for an origin.
    pub fn get_reverse_route(&self, origin: &PeerId) -> Option<&ReverseRoute> {
        self.reverse_routes.get(origin)
    }

    /// Remove a reverse route (after RREP processed).
    pub fn remove_reverse_route(&mut self, origin: &PeerId) -> Option<ReverseRoute> {
        self.reverse_routes.remove(origin)
    }

    // --- Request Deduplication ---

    /// Check if we've seen this request before.
    pub fn has_seen_request(&self, origin: &PeerId, id: RequestId) -> bool {
        self.seen_requests.contains_key(&(*origin, id))
    }

    /// Mark a request as seen.
    pub fn mark_request_seen(&mut self, origin: PeerId, id: RequestId) {
        let key = (origin, id);
        if self.seen_requests.insert(key, ()).is_none() {
            self.seen_order.push_back(key);
            // Opportunistic cleanup
            self.cleanup_seen();
        }
    }

    /// Clean up old seen requests if over limit.
    fn cleanup_seen(&mut self) {
        while self.seen_order.len() > self.max_seen {
            if let Some(key) = self.seen_order.pop_front() {
                self.seen_requests.remove(&key);
            }
        }
    }

    // --- Statistics ---

    /// Number of cached routes.
    pub fn route_count(&self) -> usize {
        self.routes.len()
    }

    /// Number of tracked seen requests.
    pub fn seen_count(&self) -> usize {
        self.seen_requests.len()
    }
}

/// Messages waiting for route discovery.
#[derive(Debug)]
pub struct PendingQueue {
    /// Destination -> queued messages.
    pending: HashMap<PeerId, VecDeque<PendingMessage>>,
    /// Maximum messages per destination.
    max_per_dest: usize,
    /// Maximum total pending messages.
    max_total: usize,
    /// Current total count.
    total: usize,
    /// Timeout for pending messages.
    timeout: Duration,
}

/// A message waiting for route discovery.
#[derive(Debug, Clone)]
pub struct PendingMessage {
    pub id: u64,
    pub payload: Vec<u8>,
    /// When the message was queued.
    pub queued_at: Instant,
}

impl PendingQueue {
    /// Create a new pending queue.
    pub fn new(max_per_dest: usize, max_total: usize, timeout: Duration) -> Self {
        Self {
            pending: HashMap::new(),
            max_per_dest,
            max_total,
            total: 0,
            timeout,
        }
    }

    /// Create with default settings.
    pub fn with_defaults() -> Self {
        Self::new(100, 1000, DEFAULT_PENDING_TIMEOUT)
    }

    /// Queue a message for a destination.
    /// Returns false if queue is full.
    pub fn enqueue(&mut self, destination: PeerId, id: u64, payload: Vec<u8>) -> bool {
        if self.total >= self.max_total {
            return false;
        }

        let queue = self.pending.entry(destination).or_default();
        if queue.len() >= self.max_per_dest {
            return false;
        }

        queue.push_back(PendingMessage {
            id,
            payload,
            queued_at: Instant::now(),
        });
        self.total += 1;
        true
    }

    /// Expire old pending messages that have exceeded the timeout.
    /// Returns expired (destination, message) pairs.
    pub fn expire_old(&mut self) -> Vec<(PeerId, PendingMessage)> {
        let now = Instant::now();
        let mut expired = Vec::new();

        for (dest, queue) in &mut self.pending {
            // Pop expired messages from front (messages are time-ordered)
            while queue.front().is_some_and(|m| now.duration_since(m.queued_at) >= self.timeout) {
                if let Some(msg) = queue.pop_front() {
                    self.total -= 1;
                    expired.push((*dest, msg));
                }
            }
        }
        self.pending.retain(|_, q| !q.is_empty());
        expired
    }

    /// Check if there are pending messages for a destination.
    pub fn has_pending(&self, destination: &PeerId) -> bool {
        self.pending
            .get(destination)
            .is_some_and(|q| !q.is_empty())
    }

    /// Drain all pending messages for a destination.
    pub fn drain(&mut self, destination: &PeerId) -> Vec<PendingMessage> {
        if let Some(queue) = self.pending.remove(destination) {
            self.total -= queue.len();
            queue.into_iter().collect()
        } else {
            vec![]
        }
    }

    /// Get all destinations with pending messages.
    pub fn pending_destinations(&self) -> Vec<PeerId> {
        self.pending
            .iter()
            .filter(|(_, q)| !q.is_empty())
            .map(|(d, _)| *d)
            .collect()
    }

    /// Total number of pending messages.
    pub fn len(&self) -> usize {
        self.total
    }

    /// Check if empty.
    pub fn is_empty(&self) -> bool {
        self.total == 0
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
    fn test_add_and_get_route() {
        let mut cache = RouteCache::with_defaults();
        let dest = random_peer();
        let next = random_peer();
        let path = vec![next, dest];

        cache.add_route(dest, next, path.clone());

        let route = cache.get_route(&dest).unwrap();
        assert_eq!(route.next_hop, next);
        assert_eq!(route.hop_count, 1);
    }

    #[test]
    fn test_invalidate_routes_via() {
        let mut cache = RouteCache::with_defaults();
        let next = random_peer();
        let dest1 = random_peer();
        let dest2 = random_peer();
        let dest3 = random_peer();
        let other_next = random_peer();

        cache.add_route(dest1, next, vec![next, dest1]);
        cache.add_route(dest2, next, vec![next, dest2]);
        cache.add_route(dest3, other_next, vec![other_next, dest3]);

        let invalidated = cache.invalidate_routes_via(&next);
        assert_eq!(invalidated.len(), 2);
        assert!(invalidated.contains(&dest1));
        assert!(invalidated.contains(&dest2));
        assert!(cache.has_route(&dest3));
        assert!(!cache.has_route(&dest1));
    }

    #[test]
    fn test_seen_request_dedup() {
        let mut cache = RouteCache::new(3);
        let origin = random_peer();

        assert!(!cache.has_seen_request(&origin, 1));
        cache.mark_request_seen(origin, 1);
        assert!(cache.has_seen_request(&origin, 1));
        assert!(!cache.has_seen_request(&origin, 2));
    }

    #[test]
    fn test_seen_cleanup() {
        let mut cache = RouteCache::new(2);
        let origin = random_peer();

        cache.mark_request_seen(origin, 1);
        cache.mark_request_seen(origin, 2);
        cache.mark_request_seen(origin, 3);

        // Oldest should be evicted
        assert!(!cache.has_seen_request(&origin, 1));
        assert!(cache.has_seen_request(&origin, 2));
        assert!(cache.has_seen_request(&origin, 3));
    }

    #[test]
    fn test_pending_queue() {
        let mut queue = PendingQueue::with_defaults();
        let dest = random_peer();

        assert!(!queue.has_pending(&dest));

        queue.enqueue(dest, 1, b"hello".to_vec());
        queue.enqueue(dest, 2, b"world".to_vec());

        assert!(queue.has_pending(&dest));
        assert_eq!(queue.len(), 2);

        let messages = queue.drain(&dest);
        assert_eq!(messages.len(), 2);
        assert!(!queue.has_pending(&dest));
        assert_eq!(queue.len(), 0);
    }

    #[test]
    fn test_pending_queue_limits() {
        let mut queue = PendingQueue::new(2, 3, DEFAULT_PENDING_TIMEOUT);
        let dest1 = random_peer();
        let dest2 = random_peer();

        assert!(queue.enqueue(dest1, 1, vec![]));
        assert!(queue.enqueue(dest1, 2, vec![]));
        assert!(!queue.enqueue(dest1, 3, vec![])); // per-dest limit

        assert!(queue.enqueue(dest2, 4, vec![]));
        assert!(!queue.enqueue(dest2, 5, vec![])); // total limit
    }
}
