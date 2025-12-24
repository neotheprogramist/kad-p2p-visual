//! Swarm builder and initialization.

use crate::network::{behaviour::PeerBehaviour, config::NetworkConfig, error::NetworkError, routed_message};
use libp2p::{
    autonat, connection_limits, dcutr, gossipsub, identify, kad, mdns, noise, ping, relay, yamux,
    swarm::{Config as SwarmConfig, SwarmEvent}, Multiaddr, PeerId, Swarm, SwarmBuilder,
};
use std::{collections::hash_map::DefaultHasher, hash::{Hash, Hasher}, num::NonZeroUsize, time::Duration};

pub type PeerSwarm = Swarm<PeerBehaviour>;
pub type PeerSwarmEvent = SwarmEvent<<PeerBehaviour as libp2p::swarm::NetworkBehaviour>::ToSwarm>;

/// Build a QUIC swarm with relay client support.
pub async fn build_swarm(config: &NetworkConfig) -> Result<PeerSwarm, NetworkError> {
    let idle_timeout = config.idle_timeout();
    let config = config.clone();

    Ok(SwarmBuilder::with_new_identity()
        .with_tokio()
        .with_quic()
        .with_relay_client(noise::Config::new, yamux::Config::default)?
        .with_behaviour(|key, relay_client| build_behaviour(key, relay_client, &config))?
        .with_swarm_config(|_: SwarmConfig| SwarmConfig::with_tokio_executor().with_idle_connection_timeout(idle_timeout))
        .build())
}

fn build_behaviour(key: &libp2p::identity::Keypair, relay_client: relay::client::Behaviour, config: &NetworkConfig) -> PeerBehaviour {
    let peer_id = key.public().to_peer_id();
    let half = config.max_connections / 2;

    let gossipsub = gossipsub::Behaviour::new(
        gossipsub::MessageAuthenticity::Signed(key.clone()),
        gossipsub::ConfigBuilder::default()
            .heartbeat_interval(Duration::from_secs(10))
            .validation_mode(gossipsub::ValidationMode::Strict)
            .message_id_fn(|msg: &gossipsub::Message| {
                let mut h = DefaultHasher::new();
                msg.data.hash(&mut h);
                msg.source.hash(&mut h);
                gossipsub::MessageId::from(h.finish().to_string())
            })
            .max_transmit_size(65536)
            .build()
            .expect("gossipsub config"),
    ).expect("gossipsub");

    let mut kad_config = kad::Config::new(libp2p::StreamProtocol::new("/kad-p2p-visual/kad/1.0.0"));
    kad_config.set_replication_factor(NonZeroUsize::new(config.k_bucket_size).unwrap_or(NonZeroUsize::MIN));

    PeerBehaviour {
        connection_limits: connection_limits::Behaviour::new(
            connection_limits::ConnectionLimits::default()
                .with_max_established_incoming(Some(half))
                .with_max_established_outgoing(Some(half))
                .with_max_established_per_peer(Some(4))
                .with_max_pending_incoming(Some(16))
                .with_max_pending_outgoing(Some(16)),
        ),
        kademlia: kad::Behaviour::with_config(peer_id, kad::store::MemoryStore::new(peer_id), kad_config),
        gossipsub,
        mdns: mdns::tokio::Behaviour::new(mdns::Config::default(), peer_id).expect("mdns"),
        identify: identify::Behaviour::new(
            identify::Config::new("/kad-p2p-visual/1.0.0".into(), key.public()).with_push_listen_addr_updates(true),
        ),
        ping: ping::Behaviour::new(ping::Config::new().with_interval(Duration::from_secs(15))),
        relay_server: relay::Behaviour::new(peer_id, relay::Config::default()),
        relay_client,
        dcutr: dcutr::Behaviour::new(peer_id),
        autonat: autonat::Behaviour::new(peer_id, autonat::Config {
            boot_delay: Duration::from_secs(5),
            refresh_interval: Duration::from_secs(30),
            only_global_ips: false,
            ..Default::default()
        }),
        routed_message: routed_message::Behaviour::new(peer_id),
    }
}

/// Initialize swarm: listen, subscribe, bootstrap.
pub async fn initialize_swarm(swarm: &mut PeerSwarm, config: &NetworkConfig) -> Result<(), NetworkError> {
    swarm.listen_on(config.listen_addr.clone())?;
    swarm.behaviour_mut().kademlia.set_mode(Some(kad::Mode::Client));
    swarm.behaviour_mut().gossipsub.subscribe(&gossipsub::IdentTopic::new(&config.topic))?;

    for addr in &config.bootstrap_peers {
        if let Some(peer_id) = extract_peer_id(addr) {
            swarm.behaviour_mut().kademlia.add_address(&peer_id, addr.clone());
        }
        swarm.dial(addr.clone())?;

        // Also listen on relay circuit via this bootstrap peer
        let relay_circuit = addr.clone().with(libp2p::multiaddr::Protocol::P2pCircuit);
        let _ = swarm.listen_on(relay_circuit);
    }

    if !config.bootstrap_peers.is_empty() {
        let _ = swarm.behaviour_mut().kademlia.bootstrap();
    }
    Ok(())
}

/// Extract PeerId from `/p2p/<peer_id>` component.
pub fn extract_peer_id(addr: &Multiaddr) -> Option<PeerId> {
    addr.iter().find_map(|p| match p {
        libp2p::multiaddr::Protocol::P2p(id) => Some(id),
        _ => None,
    })
}

/// Publish message to GossipSub topic.
pub fn publish_message(swarm: &mut PeerSwarm, topic: &str, data: Vec<u8>) -> Result<gossipsub::MessageId, NetworkError> {
    Ok(swarm.behaviour_mut().gossipsub.publish(gossipsub::IdentTopic::new(topic), data)?)
}

/// Send a direct message routed through the Kademlia network.
pub fn send_routed_message(swarm: &mut PeerSwarm, destination: PeerId, data: Vec<u8>) -> Result<u64, &'static str> {
    swarm.behaviour_mut().routed_message.send_message(destination, data)
}
