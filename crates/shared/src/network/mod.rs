//! Network module for libp2p peer-to-peer networking.
//!
//! This module implements a lazy, reactive P2P network with:
//! - AODV-style routing (RREQ/RREP/RERR)
//! - Kademlia k-bucket routing table
//! - Natural graduation of far peers
//! - No timers - all actions are event-driven

pub mod aodv;
pub mod behaviour;
pub mod config;
pub mod error;
pub mod events;
pub mod messages;
pub mod route_cache;
pub mod router;
pub mod routing_table;
pub mod swarm;

// Re-exports for convenience
pub use aodv::Behaviour as AodvBehaviour;
pub use behaviour::PeerBehaviour;
pub use config::NetworkConfig;
pub use error::NetworkError;
pub use events::VisualizationEvent;
pub use messages::{DataMessage, NetworkMessage, NetworkResponse, RouteError, RouteRequest, RouteResponse};
pub use route_cache::{PendingQueue, RouteCache, RouteEntry, DEFAULT_PENDING_TIMEOUT};
pub use router::{ReactiveRouter, RouterAction, RouterEvent};
pub use routing_table::{BucketStats, GraduationConfig, RoutingTable, XorDistance};
pub use swarm::{build_swarm, extract_peer_id, initialize_swarm, publish_message, BootstrapPeer, PeerSwarm, PeerSwarmEvent};
