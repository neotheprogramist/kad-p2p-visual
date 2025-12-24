//! Network error types.

use libp2p::{gossipsub, kad, noise, TransportError};
use std::convert::Infallible;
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
    #[error(transparent)]
    Noise(#[from] noise::Error),
}

impl From<Infallible> for NetworkError {
    fn from(e: Infallible) -> Self {
        match e {}
    }
}
