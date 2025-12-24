//! Composed NetworkBehaviour for the peer node.
//!
//! This behaviour combines:
//! - AODV: Reactive routing via request-response
//! - mDNS: Local peer discovery
//! - Identify: Address and protocol exchange
//! - GossipSub: Broadcast messaging (for pub/sub)
//! - Ping: Connection keepalive
//! - Relay: NAT traversal (server and client)
//! - DCUtR: Direct connection upgrade (hole punching)
//! - AutoNAT: NAT status detection
//! - Connection Limits: Resource protection

use crate::network::aodv;
use libp2p::{
    autonat, connection_limits, dcutr, gossipsub, identify, mdns, ping, relay,
    swarm::NetworkBehaviour,
};

/// Composed network behaviour for P2P operations.
#[derive(NetworkBehaviour)]
pub struct PeerBehaviour {
    /// Connection limits to prevent resource exhaustion.
    pub connection_limits: connection_limits::Behaviour,
    /// AODV routing protocol.
    pub aodv: aodv::Behaviour,
    /// GossipSub for broadcast pub/sub messaging.
    pub gossipsub: gossipsub::Behaviour,
    /// mDNS for local network peer discovery.
    pub mdns: mdns::tokio::Behaviour,
    /// Identify protocol for address exchange.
    pub identify: identify::Behaviour,
    /// Ping for connection liveness.
    pub ping: ping::Behaviour,
    /// Relay server for helping NATed peers.
    pub relay_server: relay::Behaviour,
    /// Relay client for NAT traversal.
    pub relay_client: relay::client::Behaviour,
    /// DCUtR for direct connection upgrade.
    pub dcutr: dcutr::Behaviour,
    /// AutoNAT for NAT status detection.
    pub autonat: autonat::Behaviour,
}
