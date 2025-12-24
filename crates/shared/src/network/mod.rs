//! Network module for libp2p peer-to-peer networking.

pub mod behaviour;
pub mod config;
pub mod error;
pub mod events;
pub mod peer_manager;
pub mod routed_message;
pub mod swarm;

pub use behaviour::PeerBehaviour;
pub use config::NetworkConfig;
pub use error::NetworkError;
pub use events::VisualizationEvent;
pub use peer_manager::{PeerInfo, PeerManager, XorDistance};
pub use routed_message::Behaviour as RoutedMessageBehaviour;
pub use swarm::{build_swarm, extract_peer_id, initialize_swarm, publish_message, send_routed_message, PeerSwarm, PeerSwarmEvent};
