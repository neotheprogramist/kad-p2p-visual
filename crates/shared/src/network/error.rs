//! Network error types.

use libp2p::{gossipsub, kad, TransportError};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum NetworkError {
    #[error(transparent)]
    Transport(#[from] TransportError<std::io::Error>),
    #[error(transparent)]
    Dial(#[from] libp2p::swarm::DialError),
    #[error(transparent)]
    Subscribe(#[from] gossipsub::SubscriptionError),
    #[error(transparent)]
    Publish(#[from] gossipsub::PublishError),
    #[error(transparent)]
    Kademlia(#[from] kad::NoKnownPeers),
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Multiaddr(#[from] libp2p::multiaddr::Error),
}
