//! P2P network peer node binary with HTTP API.

use axum::serve;
use clap::Parser;
use peer::api::{create_router, AppState, SwarmCommand};
use futures::{pin_mut, select, FutureExt, StreamExt};
use libp2p::{autonat, dcutr, gossipsub, identify, kad, mdns, ping, relay, swarm::SwarmEvent, PeerId};
use shared::{logging, network::{behaviour::PeerBehaviourEvent, build_swarm, initialize_swarm, publish_message, routed_message, send_routed_message, NetworkConfig, PeerManager, PeerSwarm, VisualizationEvent}};
use tokio::{net::TcpListener, sync::mpsc, time::interval};
use tracing::{debug, info, warn};

#[derive(Parser)]
#[command(name = "peer", about = "P2P network peer node with HTTP API")]
struct Args {
    #[command(flatten)]
    network: NetworkConfig,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    logging::init();
    let args = Args::parse();
    info!(http_addr = %args.network.http_addr, "starting");

    let mut swarm = build_swarm(&args.network).await?;
    let local = *swarm.local_peer_id();
    initialize_swarm(&mut swarm, &args.network).await?;

    let (tx, rx) = mpsc::channel::<SwarmCommand>(32);
    let state = AppState::new(local, PeerManager::new(local, args.network.k_bucket_size), tx, args.network.topic.clone());
    info!(peer_id = %local, "initialized");

    let swarm_task = run_swarm(swarm, state.clone(), rx, args.network.prune_interval(), args.network.topic.clone()).fuse();
    let http_task = run_http(state, args.network.http_addr).fuse();
    let shutdown = shared::signal().fuse();

    pin_mut!(swarm_task, http_task, shutdown);

    select! {
        r = shutdown => { let _ = r; info!("shutdown"); }
        r = swarm_task => { if let Err(e) = r { tracing::error!(error = %e, "swarm failed"); } }
        r = http_task => { if let Err(e) = r { tracing::error!(error = %e, "http failed"); } }
    }
    info!("stopped");
    Ok(())
}

async fn run_http(state: AppState, addr: std::net::SocketAddr) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    info!(addr = %addr, "HTTP listening");
    serve(TcpListener::bind(addr).await?, create_router(state)).await?;
    Ok(())
}

async fn run_swarm(mut swarm: PeerSwarm, state: AppState, mut rx: mpsc::Receiver<SwarmCommand>, prune_interval: std::time::Duration, topic: String) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let mut timer = interval(prune_interval);
    let local = *swarm.local_peer_id();

    loop {
        select! {
            _ = timer.tick().fuse() => prune(&mut swarm, &state).await,
            cmd = rx.recv().fuse() => match cmd {
                Some(SwarmCommand::Publish(data)) => match publish_message(&mut swarm, &topic, data) {
                    Ok(id) => info!(msg_id = %id, "published"),
                    Err(e) => warn!(error = %e, "publish failed"),
                },
                Some(SwarmCommand::Dial(addr)) => match swarm.dial(addr.clone()) {
                    Ok(_) => info!(addr = %addr, "dialing"),
                    Err(e) => warn!(addr = %addr, error = %e, "dial failed"),
                },
                Some(SwarmCommand::SendRoutedMessage { destination, payload }) => match send_routed_message(&mut swarm, destination, payload) {
                    Ok(msg_id) => info!(msg_id, dest = %destination, "sending routed message"),
                    Err(e) => warn!(dest = %destination, error = e, "routed message failed"),
                },
                None => break,
            },
            event = swarm.select_next_some() => handle(&mut swarm, &state, local, event).await,
        }
    }
    Ok(())
}

async fn prune(swarm: &mut PeerSwarm, state: &AppState) {
    let mut pm = state.peer_manager.write().await;
    for id in pm.get_peers_to_prune() {
        if let Some(info) = pm.get_peer(&id) {
            state.log_event(VisualizationEvent::peer_pruned(&id.to_string(), "beyond K", &info.distance.to_hex())).await;
        }
        let _ = swarm.disconnect_peer_id(id);
        pm.remove_peer(&id);
        debug!(peer = %id, "pruned");
    }
}

async fn handle(swarm: &mut PeerSwarm, state: &AppState, local: PeerId, event: SwarmEvent<PeerBehaviourEvent>) {
    match event {
        SwarmEvent::NewListenAddr { address, .. } => {
            let addr = address.clone().with(libp2p::multiaddr::Protocol::P2p(local));
            info!(addr = %addr, "listening");
            state.listen_addrs.write().await.push(address);
            state.log_event(VisualizationEvent::node_start(&local.to_string(), vec![addr.to_string()])).await;
        }
        SwarmEvent::ConnectionEstablished { peer_id, endpoint, .. } => {
            let addr = endpoint.get_remote_address();
            let (dist, total) = {
                let mut pm = state.peer_manager.write().await;
                pm.add_peer(peer_id, vec![addr.clone()]);
                (pm.distance_from_local(&peer_id), pm.peer_count())
            };
            state.log_event(VisualizationEvent::peer_connected(&peer_id.to_string(), &addr.to_string(), &dist.to_hex(), total)).await;
            swarm.behaviour_mut().gossipsub.add_explicit_peer(&peer_id);
            debug!(peer = %peer_id, total, "connected");
        }
        SwarmEvent::ConnectionClosed { peer_id, cause, .. } => {
            let total = {
                let mut pm = state.peer_manager.write().await;
                pm.remove_peer(&peer_id);
                pm.peer_count()
            };
            state.log_event(VisualizationEvent::peer_disconnected(&peer_id.to_string(), cause.as_ref().map(|e| e.to_string()), total)).await;
            debug!(peer = %peer_id, "disconnected");
        }
        SwarmEvent::Behaviour(ev) => handle_behaviour(swarm, state, ev).await,
        SwarmEvent::OutgoingConnectionError { peer_id: Some(p), error, .. } => warn!(peer = %p, error = %error, "dial failed"),
        SwarmEvent::IncomingConnectionError { error, .. } => warn!(error = %error, "incoming failed"),
        _ => {}
    }
}

async fn handle_behaviour(swarm: &mut PeerSwarm, state: &AppState, event: PeerBehaviourEvent) {
    match event {
        PeerBehaviourEvent::Mdns(mdns::Event::Discovered(peers)) => {
            for (id, addr) in peers {
                swarm.behaviour_mut().kademlia.add_address(&id, addr.clone());
                let _ = swarm.dial(addr);
            }
        }
        PeerBehaviourEvent::Kademlia(kad::Event::RoutingUpdated { peer, is_new_peer, addresses, bucket_range, .. }) => {
            let bucket = bucket_range.0.ilog2().unwrap_or(0);
            state.log_event(VisualizationEvent::kademlia_updated(&peer.to_string(), is_new_peer, bucket, addresses.iter().map(|a| a.to_string()).collect())).await;
            state.peer_manager.write().await.update_addresses(&peer, addresses.into_vec());
        }
        PeerBehaviourEvent::Kademlia(kad::Event::OutboundQueryProgressed { result: kad::QueryResult::Bootstrap(Ok(kad::BootstrapOk { num_remaining: 0, .. })), .. }) => {
            info!("bootstrap complete");
        }
        PeerBehaviourEvent::Gossipsub(gossipsub::Event::Message { message_id, message, .. }) => {
            let src = message.source.map(|p| p.to_string());
            info!(from = %src.as_deref().unwrap_or("?"), topic = %message.topic, "[msg] {}", String::from_utf8_lossy(&message.data));
            state.log_event(VisualizationEvent::gossipsub_message(&message.topic.to_string(), src, &message_id.to_string(), message.data.len())).await;
        }
        PeerBehaviourEvent::Identify(identify::Event::Received { peer_id, info, .. }) => {
            for addr in info.listen_addrs { swarm.behaviour_mut().kademlia.add_address(&peer_id, addr); }
        }
        PeerBehaviourEvent::RelayServer(relay::Event::ReservationReqAccepted { src_peer_id, .. }) => {
            state.log_event(VisualizationEvent::relay_reservation(&src_peer_id.to_string())).await;
            info!(peer = %src_peer_id, "relay reservation accepted");
        }
        PeerBehaviourEvent::RelayClient(relay::client::Event::ReservationReqAccepted { relay_peer_id, .. }) => {
            state.log_event(VisualizationEvent::relay_reservation(&relay_peer_id.to_string())).await;
            info!(relay = %relay_peer_id, "relay reservation accepted");
        }
        PeerBehaviourEvent::RelayClient(relay::client::Event::InboundCircuitEstablished { src_peer_id, .. }) => {
            state.log_event(VisualizationEvent::relay_circuit("inbound", &src_peer_id.to_string())).await;
            info!(peer = %src_peer_id, "inbound relay circuit");
        }
        PeerBehaviourEvent::RelayClient(relay::client::Event::OutboundCircuitEstablished { relay_peer_id, .. }) => {
            state.log_event(VisualizationEvent::relay_circuit(&relay_peer_id.to_string(), "outbound")).await;
            info!(relay = %relay_peer_id, "outbound relay circuit");
        }
        PeerBehaviourEvent::Dcutr(dcutr::Event { remote_peer_id, result: Ok(_) }) => {
            state.log_event(VisualizationEvent::direct_upgrade(&remote_peer_id.to_string())).await;
            info!(peer = %remote_peer_id, "hole punch succeeded");
        }
        PeerBehaviourEvent::Dcutr(dcutr::Event { remote_peer_id, result: Err(ref e) }) => {
            state.log_event(VisualizationEvent::hole_punch_failed(&remote_peer_id.to_string(), &format!("{e:?}"))).await;
            warn!(peer = %remote_peer_id, error = ?e, "hole punch failed");
        }
        PeerBehaviourEvent::Autonat(autonat::Event::StatusChanged { old, new }) => {
            state.log_event(VisualizationEvent::nat_changed(&format!("{old:?}"), &format!("{new:?}"))).await;
            info!(?old, ?new, "NAT status changed");
            if let autonat::NatStatus::Public(ref addr) = new {
                swarm.add_external_address(addr.clone());
                if swarm.behaviour().kademlia.mode() != kad::Mode::Server {
                    swarm.behaviour_mut().kademlia.set_mode(Some(kad::Mode::Server));
                    state.log_event(VisualizationEvent::kademlia_mode("Client", "Server")).await;
                    info!(addr = %addr, "switching to server mode");
                }
                state.log_event(VisualizationEvent::external_address(&addr.to_string(), "autonat")).await;
            }
        }
        PeerBehaviourEvent::Ping(ping::Event { peer, result: Err(e), .. }) => warn!(peer = %peer, error = %e, "ping failed"),
        PeerBehaviourEvent::RoutedMessage(routed_message::Event::MessageReceived { source, message_id, payload, hops }) => {
            info!(from = %source, msg_id = message_id, hops, size = payload.len(), "[routed] {}", String::from_utf8_lossy(&payload[..payload.len().min(256)]));
            state.log_event(VisualizationEvent::routed_message_received(&source.to_string(), message_id, hops, payload.len())).await;
        }
        PeerBehaviourEvent::RoutedMessage(routed_message::Event::MessageForwarded { message_id, next_hop, hops }) => {
            debug!(msg_id = message_id, next_hop = %next_hop, hops, "forwarded");
            state.log_event(VisualizationEvent::routed_message_forwarded(message_id, &next_hop.to_string(), hops)).await;
        }
        PeerBehaviourEvent::RoutedMessage(routed_message::Event::RoutingFailed { message_id, destination, reason }) => {
            warn!(msg_id = message_id, dest = %destination, %reason, "routing failed");
            state.log_event(VisualizationEvent::routed_message_failed(message_id, &destination.to_string(), &reason)).await;
        }
        _ => {}
    }
}
