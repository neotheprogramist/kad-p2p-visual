//! AODV-style routing messages.

use libp2p::PeerId;
use serde::{Deserialize, Serialize};

pub const MAX_TTL: u8 = 32;
pub const MAX_PAYLOAD_SIZE: usize = 60000;
pub const PROTOCOL_NAME: &str = "/kad-p2p-visual/aodv/1.0.0";
pub type RequestId = u64;

/// Route Request - flooded to discover path to destination.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RouteRequest {
    pub id: RequestId,
    pub origin: PeerId,
    pub target: PeerId,
    pub hops: Vec<PeerId>,
    pub ttl: u8,
}

impl RouteRequest {
    pub fn new(id: RequestId, origin: PeerId, target: PeerId) -> Self {
        Self { id, origin, target, hops: vec![origin], ttl: MAX_TTL }
    }

    pub fn contains_peer(&self, peer: &PeerId) -> bool { self.hops.contains(peer) }

    pub fn forward(&self, local: PeerId) -> Option<Self> {
        (self.ttl > 1).then(|| {
            let mut new = self.clone();
            new.hops.push(local);
            new.ttl -= 1;
            new
        })
    }
}

/// Route Response - unicast back to origin via reverse path.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RouteResponse {
    pub id: RequestId,
    pub origin: PeerId,
    pub target: PeerId,
    pub path: Vec<PeerId>,
}

impl RouteResponse {
    pub fn new(id: RequestId, origin: PeerId, target: PeerId, path: Vec<PeerId>) -> Self {
        Self { id, origin, target, path }
    }
}

/// Route Error - propagated when a link breaks.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RouteError {
    pub reporter: PeerId,
    pub unreachable: Vec<PeerId>,
}

impl RouteError {
    pub fn new(reporter: PeerId, unreachable: Vec<PeerId>) -> Self {
        Self { reporter, unreachable }
    }
}

/// Data message routed through the network.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DataMessage {
    pub id: u64,
    pub source: PeerId,
    pub destination: PeerId,
    pub hop_count: u8,
    pub payload: Vec<u8>,
}

impl DataMessage {
    pub fn new(id: u64, source: PeerId, destination: PeerId, payload: Vec<u8>) -> Self {
        Self { id, source, destination, hop_count: 0, payload }
    }

    pub fn forwarded(&self) -> Self {
        let mut new = self.clone();
        new.hop_count = new.hop_count.saturating_add(1);
        new
    }
}

/// All network message types.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum NetworkMessage {
    RouteRequest(RouteRequest),
    RouteResponse(RouteResponse),
    RouteError(RouteError),
    Data(DataMessage),
}

/// Response to a network message.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum NetworkResponse { Accepted }

#[cfg(test)]
mod tests {
    use super::*;
    use libp2p::identity::Keypair;

    fn random_peer() -> PeerId { Keypair::generate_ed25519().public().to_peer_id() }

    #[test]
    fn test_rreq_forward() {
        let rreq = RouteRequest::new(1, random_peer(), random_peer());
        let fwd = rreq.forward(random_peer()).unwrap();
        assert_eq!(fwd.hops.len(), 2);
        assert_eq!(fwd.ttl, MAX_TTL - 1);
    }

    #[test]
    fn test_rreq_ttl_expiry() {
        let mut rreq = RouteRequest::new(1, random_peer(), random_peer());
        rreq.ttl = 1;
        assert!(rreq.forward(random_peer()).is_none());
    }

    #[test]
    fn test_rerr_affects() {
        let rerr = RouteError::new(random_peer(), vec![random_peer()]);
        assert!(rerr.unreachable.len() == 1);
    }

    #[test]
    fn test_data_message_forward() {
        let msg = DataMessage::new(1, random_peer(), random_peer(), b"hello".to_vec());
        assert_eq!(msg.hop_count, 0);
        assert_eq!(msg.forwarded().hop_count, 1);
    }
}
