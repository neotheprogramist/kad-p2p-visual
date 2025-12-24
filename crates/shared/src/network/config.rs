//! Network configuration for peer nodes.
//!
//! This configuration is timer-free and supports lazy/reactive operation.

use clap::Parser;
use libp2p::Multiaddr;
use std::{net::SocketAddr, time::Duration};

use super::routing_table::GraduationConfig;

/// Network configuration parsed from CLI arguments and environment variables.
#[derive(Debug, Clone, Parser)]
pub struct NetworkConfig {
    /// Address to listen on for P2P connections.
    #[arg(short, long, env = "LISTEN_ADDR", default_value = "/ip4/0.0.0.0/udp/0/quic-v1")]
    pub listen_addr: Multiaddr,

    /// HTTP API address.
    #[arg(long, env = "HTTP_ADDR", default_value = "0.0.0.0:8080")]
    pub http_addr: SocketAddr,

    /// Bootstrap peers to store (dialed lazily when needed).
    /// Also used as relay servers for NAT traversal.
    #[arg(short, long, env = "BOOTSTRAP_PEERS", value_delimiter = ',')]
    pub bootstrap_peers: Vec<Multiaddr>,

    /// Maximum total connections.
    #[arg(long, env = "MAX_CONNECTIONS", default_value = "50")]
    pub max_connections: u32,

    /// K-bucket size (max peers per bucket).
    #[arg(long, env = "K_BUCKET_SIZE", default_value = "20")]
    pub k_bucket_size: usize,

    /// GossipSub topic for broadcast messages.
    #[arg(long, env = "TOPIC", default_value = "kad-p2p-visual")]
    pub topic: String,

    /// Idle connection timeout in seconds.
    #[arg(long, env = "IDLE_TIMEOUT_SECS", default_value = "60")]
    pub idle_timeout_secs: u64,

    // --- Graduation thresholds ---

    /// Minimum total peers before graduating anyone.
    #[arg(long, env = "MIN_CONNECTIONS", default_value = "5")]
    pub min_connections: usize,

    /// Minimum close peers before graduating far peers.
    #[arg(long, env = "MIN_CLOSE_PEERS", default_value = "3")]
    pub min_close_peers: usize,

    /// Bucket index threshold for "close" peers (0 to this value inclusive).
    /// Peers in buckets above this threshold are "far" and eligible for graduation.
    #[arg(long, env = "CLOSE_BUCKET_THRESHOLD", default_value = "10")]
    pub close_bucket_threshold: usize,
}

impl NetworkConfig {
    /// Get idle connection timeout.
    pub fn idle_timeout(&self) -> Duration {
        Duration::from_secs(self.idle_timeout_secs)
    }

    /// Build graduation config from network config.
    pub fn graduation_config(&self) -> GraduationConfig {
        GraduationConfig {
            min_connections: self.min_connections,
            min_close_peers: self.min_close_peers,
            close_bucket_threshold: self.close_bucket_threshold,
        }
    }
}

impl Default for NetworkConfig {
    fn default() -> Self {
        Self {
            listen_addr: "/ip4/0.0.0.0/udp/0/quic-v1".parse().unwrap(),
            http_addr: "0.0.0.0:8080".parse().unwrap(),
            bootstrap_peers: Vec::new(),
            max_connections: 50,
            k_bucket_size: 20,
            topic: "kad-p2p-visual".into(),
            idle_timeout_secs: 60,
            min_connections: 5,
            min_close_peers: 3,
            close_bucket_threshold: 10,
        }
    }
}
