//! Network configuration for peer nodes.

use clap::Parser;
use libp2p::Multiaddr;
use std::{net::SocketAddr, time::Duration};

#[derive(Debug, Clone, Parser)]
pub struct NetworkConfig {
    #[arg(short, long, env = "LISTEN_ADDR", default_value = "/ip4/0.0.0.0/udp/0/quic-v1")]
    pub listen_addr: Multiaddr,

    #[arg(long, env = "HTTP_ADDR", default_value = "0.0.0.0:8080")]
    pub http_addr: SocketAddr,

    /// Bootstrap peers to dial on startup. Also used as relay servers for NAT traversal.
    #[arg(short, long, env = "BOOTSTRAP_PEERS", value_delimiter = ',')]
    pub bootstrap_peers: Vec<Multiaddr>,

    #[arg(long, env = "MAX_CONNECTIONS", default_value = "50")]
    pub max_connections: u32,

    #[arg(long, env = "K_BUCKET_SIZE", default_value = "20")]
    pub k_bucket_size: usize,

    #[arg(long, env = "TOPIC", default_value = "kad-p2p-visual")]
    pub topic: String,

    #[arg(long, env = "IDLE_TIMEOUT_SECS", default_value = "60")]
    pub idle_timeout_secs: u64,

    #[arg(long, env = "PRUNE_INTERVAL_SECS", default_value = "30")]
    pub prune_interval_secs: u64,
}

impl NetworkConfig {
    pub fn idle_timeout(&self) -> Duration { Duration::from_secs(self.idle_timeout_secs) }
    pub fn prune_interval(&self) -> Duration { Duration::from_secs(self.prune_interval_secs) }
}
