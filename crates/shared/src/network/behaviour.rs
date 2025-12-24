//! Composed NetworkBehaviour for the peer node.

use crate::network::routed_message;
use libp2p::{
    autonat, connection_limits, dcutr, gossipsub, identify, kad, mdns, ping, relay,
    swarm::NetworkBehaviour,
};

#[derive(NetworkBehaviour)]
pub struct PeerBehaviour {
    pub connection_limits: connection_limits::Behaviour,
    pub kademlia: kad::Behaviour<kad::store::MemoryStore>,
    pub gossipsub: gossipsub::Behaviour,
    pub mdns: mdns::tokio::Behaviour,
    pub identify: identify::Behaviour,
    pub ping: ping::Behaviour,
    pub relay_server: relay::Behaviour,
    pub relay_client: relay::client::Behaviour,
    pub dcutr: dcutr::Behaviour,
    pub autonat: autonat::Behaviour,
    pub routed_message: routed_message::Behaviour,
}
