//! Reactive AODV-style router.
//!
//! The router doesn't execute network actions directly. Instead, it processes
//! events and returns action descriptors for the network layer to execute.
//! This separation enables clean testing and clear boundaries.

use libp2p::{Multiaddr, PeerId};
use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};

use super::messages::{
    DataMessage, NetworkMessage, RequestId, RouteError, RouteRequest, RouteResponse, MAX_TTL,
};
use super::route_cache::{PendingQueue, RouteCache};
use super::routing_table::{GraduationConfig, RoutingTable, XorDistance};

/// Actions the network layer should execute.
#[derive(Debug, Clone)]
pub enum RouterAction {
    /// Send a message to a directly connected peer.
    SendDirect {
        to: PeerId,
        message: NetworkMessage,
    },
    /// Flood a message to all neighbors except excluded peers.
    Flood {
        message: NetworkMessage,
        exclude: Vec<PeerId>,
    },
    /// Dial a peer at the given address.
    Dial { peer_id: PeerId, addr: Multiaddr },
    /// Disconnect from a peer (graduation).
    Graduate { peer_id: PeerId },
    /// Deliver a message to the local application.
    DeliverLocal {
        source: PeerId,
        message_id: u64,
        payload: Vec<u8>,
        hops: u8,
    },
    /// Notify application of routing failure.
    RoutingFailed {
        message_id: u64,
        destination: PeerId,
        reason: String,
    },
}

/// Events that the router processes.
#[derive(Debug, Clone)]
pub enum RouterEvent {
    /// A new peer connection was established.
    ConnectionEstablished {
        peer_id: PeerId,
        addresses: Vec<Multiaddr>,
    },
    /// A peer connection was closed.
    ConnectionClosed { peer_id: PeerId },
    /// Received a network message from a peer.
    MessageReceived {
        from: PeerId,
        message: NetworkMessage,
    },
    /// Application wants to send a message.
    SendMessage {
        destination: PeerId,
        payload: Vec<u8>,
    },
    /// Bootstrap peer should be dialed.
    DialBootstrap { peer_id: PeerId, addr: Multiaddr },
}

/// Reactive AODV-style router.
///
/// This router:
/// - Maintains a Kademlia-style routing table with k-buckets
/// - Caches routes discovered via RREQ/RREP
/// - Queues messages pending route discovery
/// - Evaluates graduation of far peers
/// - Never uses timers - all actions are event-driven
#[derive(Debug)]
pub struct ReactiveRouter {
    local_peer_id: PeerId,
    routing_table: RoutingTable,
    route_cache: RouteCache,
    pending_queue: PendingQueue,
    next_message_id: u64,
    next_request_id: RequestId,
    /// Bootstrap peers (stored but not dialed until needed).
    bootstrap_peers: Vec<(PeerId, Multiaddr)>,
    /// Whether we've done the initial self-lookup.
    did_self_lookup: bool,
}

impl ReactiveRouter {
    /// Create a new reactive router.
    pub fn new(
        local_peer_id: PeerId,
        k: usize,
        graduation_config: GraduationConfig,
    ) -> Self {
        // Derive initial IDs from peer ID for uniqueness
        let mut hasher = DefaultHasher::new();
        local_peer_id.hash(&mut hasher);
        let seed = hasher.finish();

        Self {
            local_peer_id,
            routing_table: RoutingTable::new(local_peer_id, k, graduation_config),
            route_cache: RouteCache::with_defaults(),
            pending_queue: PendingQueue::with_defaults(),
            next_message_id: seed,
            next_request_id: seed,
            bootstrap_peers: Vec::new(),
            did_self_lookup: false,
        }
    }

    /// Create with default settings.
    pub fn with_defaults(local_peer_id: PeerId) -> Self {
        Self::new(local_peer_id, 20, GraduationConfig::default())
    }

    /// Get local peer ID.
    pub fn local_peer_id(&self) -> &PeerId {
        &self.local_peer_id
    }

    /// Add a bootstrap peer (stored, not dialed yet).
    pub fn add_bootstrap(&mut self, peer_id: PeerId, addr: Multiaddr) {
        self.bootstrap_peers.push((peer_id, addr));
    }

    /// Generate next message ID.
    fn next_message_id(&mut self) -> u64 {
        let id = self.next_message_id;
        self.next_message_id = self.next_message_id.wrapping_add(1);
        id
    }

    /// Generate next request ID.
    fn next_request_id(&mut self) -> RequestId {
        let id = self.next_request_id;
        self.next_request_id = self.next_request_id.wrapping_add(1);
        id
    }

    /// Process an event and return actions to execute.
    pub fn handle_event(&mut self, event: RouterEvent) -> Vec<RouterAction> {
        match event {
            RouterEvent::ConnectionEstablished { peer_id, addresses } => {
                self.handle_connection_established(peer_id, addresses)
            }
            RouterEvent::ConnectionClosed { peer_id } => {
                self.handle_connection_closed(peer_id)
            }
            RouterEvent::MessageReceived { from, message } => {
                self.handle_message_received(from, message)
            }
            RouterEvent::SendMessage { destination, payload } => {
                self.handle_send_message(destination, payload)
            }
            RouterEvent::DialBootstrap { peer_id, addr } => {
                vec![RouterAction::Dial { peer_id, addr }]
            }
        }
    }

    /// Handle new connection.
    fn handle_connection_established(
        &mut self,
        peer_id: PeerId,
        addresses: Vec<Multiaddr>,
    ) -> Vec<RouterAction> {
        let mut actions = Vec::new();

        // Add to routing table
        let _evicted = self.routing_table.add_peer(peer_id, addresses);

        // Check for pending messages to this peer (direct delivery)
        if self.pending_queue.has_pending(&peer_id) {
            let messages = self.pending_queue.drain(&peer_id);
            for msg in messages {
                let data_msg = DataMessage::new(msg.id, self.local_peer_id, peer_id, msg.payload);
                actions.push(RouterAction::SendDirect {
                    to: peer_id,
                    message: NetworkMessage::Data(data_msg),
                });
            }
        }

        // Do self-lookup on first connection (to discover close peers)
        if !self.did_self_lookup && self.routing_table.len() == 1 {
            self.did_self_lookup = true;
            let rreq = RouteRequest::new(
                self.next_request_id(),
                self.local_peer_id,
                self.local_peer_id, // Self-lookup
            );
            actions.push(RouterAction::Flood {
                message: NetworkMessage::RouteRequest(rreq),
                exclude: vec![],
            });
        }

        // Evaluate graduations
        for peer in self.routing_table.evaluate_graduations() {
            let stats = self.routing_table.bucket_stats();
            tracing::info!(
                peer = %peer,
                stats = %stats,
                "graduating far peer"
            );
            actions.push(RouterAction::Graduate { peer_id: peer });
        }

        actions
    }

    /// Handle connection closed.
    fn handle_connection_closed(&mut self, peer_id: PeerId) -> Vec<RouterAction> {
        let mut actions = Vec::new();

        // Remove from routing table
        self.routing_table.remove_peer(&peer_id);

        // Find routes using this peer as next_hop
        let affected = self.route_cache.routes_via(&peer_id);

        if !affected.is_empty() {
            // Collect all precursors that need RERR
            let mut all_precursors = std::collections::HashSet::new();
            let mut unreachable = Vec::new();

            for (dest, precursors) in affected {
                unreachable.push(dest);
                all_precursors.extend(precursors);
            }

            // Invalidate the routes
            self.route_cache.invalidate_routes_via(&peer_id);

            // Send RERR to precursors
            if !all_precursors.is_empty() && !unreachable.is_empty() {
                let rerr = RouteError::new(self.local_peer_id, unreachable.clone());
                for precursor in all_precursors {
                    if self.routing_table.contains(&precursor) {
                        actions.push(RouterAction::SendDirect {
                            to: precursor,
                            message: NetworkMessage::RouteError(rerr.clone()),
                        });
                    }
                }
            }

            // Fail pending messages to unreachable destinations
            for dest in unreachable {
                let pending = self.pending_queue.drain(&dest);
                for msg in pending {
                    actions.push(RouterAction::RoutingFailed {
                        message_id: msg.id,
                        destination: dest,
                        reason: "next hop disconnected".into(),
                    });
                }
            }
        }

        // If we have no peers and have bootstrap addresses, we might need to reconnect
        // But we don't dial proactively - wait for next send attempt

        actions
    }

    /// Handle received network message.
    fn handle_message_received(
        &mut self,
        from: PeerId,
        message: NetworkMessage,
    ) -> Vec<RouterAction> {
        match message {
            NetworkMessage::RouteRequest(rreq) => self.handle_rreq(from, rreq),
            NetworkMessage::RouteResponse(rrep) => self.handle_rrep(from, rrep),
            NetworkMessage::RouteError(rerr) => self.handle_rerr(from, rerr),
            NetworkMessage::Data(data) => self.handle_data(from, data),
        }
    }

    /// Handle route request.
    fn handle_rreq(&mut self, from: PeerId, rreq: RouteRequest) -> Vec<RouterAction> {
        // Check if we've seen this request
        if self.route_cache.has_seen_request(&rreq.origin, rreq.id) {
            return vec![];
        }

        // Check for loop (we're already in the path)
        if rreq.contains_peer(&self.local_peer_id) {
            return vec![];
        }

        // Mark as seen
        self.route_cache.mark_request_seen(rreq.origin, rreq.id);

        // Store reverse route for RREP
        self.route_cache.add_reverse_route(rreq.origin, from, rreq.id);

        // Are we the target?
        if rreq.target == self.local_peer_id {
            // Build path including us
            let mut path = rreq.hops.clone();
            path.push(self.local_peer_id);

            let rrep = RouteResponse::new(rreq.id, rreq.origin, self.local_peer_id, path);
            return vec![RouterAction::SendDirect {
                to: from,
                message: NetworkMessage::RouteResponse(rrep),
            }];
        }

        // Is target our neighbor?
        if self.routing_table.contains(&rreq.target) {
            let mut path = rreq.hops.clone();
            path.push(self.local_peer_id);
            path.push(rreq.target);

            let rrep = RouteResponse::new(rreq.id, rreq.origin, rreq.target, path);
            return vec![RouterAction::SendDirect {
                to: from,
                message: NetworkMessage::RouteResponse(rrep),
            }];
        }

        // Do we have a cached route to target?
        if let Some(route) = self.route_cache.get_route(&rreq.target) {
            let mut path = rreq.hops.clone();
            path.push(self.local_peer_id);
            path.extend(route.path.iter().skip(1).cloned()); // Skip our ID in cached path

            let rrep = RouteResponse::new(rreq.id, rreq.origin, rreq.target, path);
            return vec![RouterAction::SendDirect {
                to: from,
                message: NetworkMessage::RouteResponse(rrep),
            }];
        }

        // Forward the RREQ
        if let Some(forwarded) = rreq.forward(self.local_peer_id) {
            // Exclude peers already in the path
            let exclude: Vec<_> = forwarded.hops.clone();
            return vec![RouterAction::Flood {
                message: NetworkMessage::RouteRequest(forwarded),
                exclude,
            }];
        }

        vec![] // TTL expired
    }

    /// Handle route response.
    fn handle_rrep(&mut self, from: PeerId, rrep: RouteResponse) -> Vec<RouterAction> {
        let mut actions = Vec::new();

        // Find our position in the path
        let our_pos = rrep.path.iter().position(|p| p == &self.local_peer_id);

        // Cache the forward route (from us to target)
        if let Some(pos) = our_pos
            && pos + 1 < rrep.path.len()
        {
            let next_hop = rrep.path[pos + 1];
            let forward_path: Vec<_> = rrep.path[pos..].to_vec();
            self.route_cache.add_route(rrep.target, next_hop, forward_path);

            // Add the forwarder as precursor (they forward through us)
            self.route_cache.add_precursor(&rrep.target, from);
        }

        // Are we the origin?
        if rrep.origin == self.local_peer_id {
            // Clean up reverse route - we no longer need it
            self.route_cache.remove_reverse_route(&rrep.target);

            // Drain pending messages to target
            let pending = self.pending_queue.drain(&rrep.target);
            for msg in pending {
                if let Some(route) = self.route_cache.get_route(&rrep.target) {
                    let data = DataMessage::new(msg.id, self.local_peer_id, rrep.target, msg.payload);
                    actions.push(RouterAction::SendDirect {
                        to: route.next_hop,
                        message: NetworkMessage::Data(data),
                    });
                }
            }
        } else {
            // Forward RREP toward origin and clean up reverse route
            if let Some(reverse) = self.route_cache.remove_reverse_route(&rrep.origin) {
                actions.push(RouterAction::SendDirect {
                    to: reverse.next_hop,
                    message: NetworkMessage::RouteResponse(rrep),
                });
            }
        }

        actions
    }

    /// Handle route error.
    fn handle_rerr(&mut self, from: PeerId, rerr: RouteError) -> Vec<RouterAction> {
        let mut actions = Vec::new();
        let mut our_precursors = std::collections::HashSet::new();
        let mut our_unreachable = Vec::new();

        for dest in &rerr.unreachable {
            // Check if our route to this dest uses the reporter as next_hop
            if let Some(route) = self.route_cache.get_route(dest)
                && (route.next_hop == from || route.next_hop == rerr.reporter)
            {
                // Collect our precursors before invalidating
                our_precursors.extend(route.precursors.clone());
                our_unreachable.push(*dest);
            }
        }

        // Invalidate affected routes
        for dest in &our_unreachable {
            self.route_cache.invalidate_route(dest);

            // Fail pending messages
            let pending = self.pending_queue.drain(dest);
            for msg in pending {
                actions.push(RouterAction::RoutingFailed {
                    message_id: msg.id,
                    destination: *dest,
                    reason: "route error received".into(),
                });
            }
        }

        // Propagate RERR to our precursors
        if !our_unreachable.is_empty() && !our_precursors.is_empty() {
            let our_rerr = RouteError::new(self.local_peer_id, our_unreachable);
            for precursor in our_precursors {
                if self.routing_table.contains(&precursor) {
                    actions.push(RouterAction::SendDirect {
                        to: precursor,
                        message: NetworkMessage::RouteError(our_rerr.clone()),
                    });
                }
            }
        }

        actions
    }

    /// Handle data message.
    fn handle_data(&mut self, from: PeerId, data: DataMessage) -> Vec<RouterAction> {
        // Are we the destination?
        if data.destination == self.local_peer_id {
            return vec![RouterAction::DeliverLocal {
                source: data.source,
                message_id: data.id,
                payload: data.payload,
                hops: data.hop_count,
            }];
        }

        // Check hop limit
        if data.hop_count >= MAX_TTL {
            return vec![RouterAction::RoutingFailed {
                message_id: data.id,
                destination: data.destination,
                reason: "max hops exceeded".into(),
            }];
        }

        // Forward via cached route
        if let Some(route) = self.route_cache.get_route(&data.destination) {
            let next_hop = route.next_hop;
            let forwarded = data.forwarded();

            // Add sender as precursor
            self.route_cache.add_precursor(&data.destination, from);

            return vec![RouterAction::SendDirect {
                to: next_hop,
                message: NetworkMessage::Data(forwarded),
            }];
        }

        // Try direct if neighbor
        if self.routing_table.contains(&data.destination) {
            let forwarded = data.forwarded();
            return vec![RouterAction::SendDirect {
                to: data.destination,
                message: NetworkMessage::Data(forwarded),
            }];
        }

        // No route - fail
        vec![RouterAction::RoutingFailed {
            message_id: data.id,
            destination: data.destination,
            reason: "no route while forwarding".into(),
        }]
    }

    /// Handle application send request.
    fn handle_send_message(
        &mut self,
        destination: PeerId,
        payload: Vec<u8>,
    ) -> Vec<RouterAction> {
        let mut actions = Vec::new();
        let msg_id = self.next_message_id();

        // Sending to self?
        if destination == self.local_peer_id {
            return vec![RouterAction::DeliverLocal {
                source: self.local_peer_id,
                message_id: msg_id,
                payload,
                hops: 0,
            }];
        }

        // Do we need to dial bootstrap first?
        if self.routing_table.is_empty() {
            // Queue the message
            if !self.pending_queue.enqueue(destination, msg_id, payload.clone()) {
                return vec![RouterAction::RoutingFailed {
                    message_id: msg_id,
                    destination,
                    reason: "queue full".into(),
                }];
            }

            // Dial bootstrap
            if let Some((peer_id, addr)) = self.bootstrap_peers.first().cloned() {
                return vec![RouterAction::Dial { peer_id, addr }];
            } else {
                return vec![RouterAction::RoutingFailed {
                    message_id: msg_id,
                    destination,
                    reason: "no peers and no bootstrap".into(),
                }];
            }
        }

        // Direct neighbor?
        if self.routing_table.contains(&destination) {
            let data = DataMessage::new(msg_id, self.local_peer_id, destination, payload);
            return vec![RouterAction::SendDirect {
                to: destination,
                message: NetworkMessage::Data(data),
            }];
        }

        // Cached route?
        if let Some(route) = self.route_cache.get_route(&destination) {
            let next_hop = route.next_hop;
            let data = DataMessage::new(msg_id, self.local_peer_id, destination, payload);
            return vec![RouterAction::SendDirect {
                to: next_hop,
                message: NetworkMessage::Data(data),
            }];
        }

        // Queue message and initiate route discovery
        if !self.pending_queue.enqueue(destination, msg_id, payload) {
            return vec![RouterAction::RoutingFailed {
                message_id: msg_id,
                destination,
                reason: "queue full".into(),
            }];
        }

        // Flood RREQ
        let rreq = RouteRequest::new(self.next_request_id(), self.local_peer_id, destination);
        actions.push(RouterAction::Flood {
            message: NetworkMessage::RouteRequest(rreq),
            exclude: vec![],
        });

        actions
    }

    // --- Accessors for external use ---

    /// Get routing table reference.
    pub fn routing_table(&self) -> &RoutingTable {
        &self.routing_table
    }

    /// Get route cache reference.
    pub fn route_cache(&self) -> &RouteCache {
        &self.route_cache
    }

    /// Check if we need to dial bootstrap (no peers).
    pub fn needs_bootstrap(&self) -> bool {
        self.routing_table.is_empty() && !self.bootstrap_peers.is_empty()
    }

    /// Get all neighbors.
    pub fn neighbors(&self) -> Vec<PeerId> {
        self.routing_table.neighbors()
    }

    /// Get XOR distance to a peer.
    pub fn distance_to(&self, peer: &PeerId) -> XorDistance {
        self.routing_table.distance_to(peer)
    }

    /// Get total peer count.
    pub fn peer_count(&self) -> usize {
        self.routing_table.len()
    }

    /// Check for expired pending messages and return failure actions.
    pub fn expire_pending_messages(&mut self) -> Vec<RouterAction> {
        self.pending_queue
            .expire_old()
            .into_iter()
            .map(|(destination, msg)| RouterAction::RoutingFailed {
                message_id: msg.id,
                destination,
                reason: "route discovery timeout".into(),
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use libp2p::identity::Keypair;

    fn random_peer() -> PeerId {
        Keypair::generate_ed25519().public().to_peer_id()
    }

    fn addr(port: u16) -> Multiaddr {
        format!("/ip4/127.0.0.1/udp/{}/quic-v1", port).parse().unwrap()
    }

    #[test]
    fn test_connection_established_adds_peer() {
        let local = random_peer();
        let mut router = ReactiveRouter::with_defaults(local);
        let peer = random_peer();

        let actions = router.handle_event(RouterEvent::ConnectionEstablished {
            peer_id: peer,
            addresses: vec![addr(9000)],
        });

        assert!(router.routing_table().contains(&peer));
        // Should have self-lookup action on first connection
        assert!(actions.iter().any(|a| matches!(a, RouterAction::Flood { .. })));
    }

    #[test]
    fn test_send_to_neighbor() {
        let local = random_peer();
        let mut router = ReactiveRouter::with_defaults(local);
        let peer = random_peer();

        // Establish connection
        router.handle_event(RouterEvent::ConnectionEstablished {
            peer_id: peer,
            addresses: vec![addr(9000)],
        });

        // Send message
        let actions = router.handle_event(RouterEvent::SendMessage {
            destination: peer,
            payload: b"hello".to_vec(),
        });

        // Should send directly
        assert!(actions.iter().any(|a| matches!(
            a,
            RouterAction::SendDirect { to, message: NetworkMessage::Data(_) } if *to == peer
        )));
    }

    #[test]
    fn test_send_to_unknown_triggers_rreq() {
        let local = random_peer();
        let mut router = ReactiveRouter::with_defaults(local);
        let neighbor = random_peer();
        let target = random_peer();

        // Connect to neighbor
        router.handle_event(RouterEvent::ConnectionEstablished {
            peer_id: neighbor,
            addresses: vec![addr(9000)],
        });

        // Send to unknown target
        let actions = router.handle_event(RouterEvent::SendMessage {
            destination: target,
            payload: b"hello".to_vec(),
        });

        // Should flood RREQ
        assert!(actions.iter().any(|a| matches!(
            a,
            RouterAction::Flood { message: NetworkMessage::RouteRequest(rreq), .. }
            if rreq.target == target
        )));
    }

    #[test]
    fn test_rreq_reaches_target_generates_rrep() {
        let local = random_peer();
        let mut router = ReactiveRouter::with_defaults(local);
        let origin = random_peer();
        let forwarder = random_peer();

        // Connect to forwarder
        router.handle_event(RouterEvent::ConnectionEstablished {
            peer_id: forwarder,
            addresses: vec![addr(9000)],
        });

        // Receive RREQ targeting us
        let rreq = RouteRequest {
            id: 1,
            origin,
            target: local,
            hops: vec![origin, forwarder],
            ttl: 30,
        };

        let actions = router.handle_event(RouterEvent::MessageReceived {
            from: forwarder,
            message: NetworkMessage::RouteRequest(rreq),
        });

        // Should send RREP back
        assert!(actions.iter().any(|a| matches!(
            a,
            RouterAction::SendDirect { to, message: NetworkMessage::RouteResponse(rrep) }
            if *to == forwarder && rrep.target == local
        )));
    }

    #[test]
    fn test_connection_closed_sends_rerr() {
        let local = random_peer();
        let mut router = ReactiveRouter::with_defaults(local);
        let next_hop = random_peer();
        let dest = random_peer();
        let precursor = random_peer();

        // Establish connections
        router.handle_event(RouterEvent::ConnectionEstablished {
            peer_id: next_hop,
            addresses: vec![],
        });
        router.handle_event(RouterEvent::ConnectionEstablished {
            peer_id: precursor,
            addresses: vec![],
        });

        // Add a cached route with precursor
        router.route_cache.add_route(dest, next_hop, vec![local, next_hop, dest]);
        router.route_cache.add_precursor(&dest, precursor);

        // Close connection to next_hop
        let actions = router.handle_event(RouterEvent::ConnectionClosed { peer_id: next_hop });

        // Should send RERR to precursor
        assert!(actions.iter().any(|a| matches!(
            a,
            RouterAction::SendDirect { to, message: NetworkMessage::RouteError(rerr) }
            if *to == precursor && rerr.unreachable.contains(&dest)
        )));
    }

    #[test]
    fn test_lazy_bootstrap_dial() {
        let local = random_peer();
        let mut router = ReactiveRouter::with_defaults(local);
        let bootstrap = random_peer();
        let bootstrap_addr = addr(9000);
        let target = random_peer();

        // Add bootstrap but don't connect
        router.add_bootstrap(bootstrap, bootstrap_addr.clone());
        assert!(router.needs_bootstrap());

        // Try to send - should dial bootstrap
        let actions = router.handle_event(RouterEvent::SendMessage {
            destination: target,
            payload: b"hello".to_vec(),
        });

        assert!(actions.iter().any(|a| matches!(
            a,
            RouterAction::Dial { peer_id, addr } if *peer_id == bootstrap && *addr == bootstrap_addr
        )));
    }
}
