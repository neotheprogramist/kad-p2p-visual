//! P2P network peer node binary with HTTP API.
//!
//! This peer uses a lazy, reactive architecture:
//! - No timers - all actions are event-driven
//! - Bootstrap peers are dialed lazily when needed
//! - Natural graduation of far peers via k-bucket evaluation

use axum::serve;
use clap::Parser;
use futures::{pin_mut, select, FutureExt, StreamExt};
use libp2p::{autonat, dcutr, gossipsub, identify, mdns, ping, relay, swarm::SwarmEvent, PeerId};
use peer::api::{create_router, AppState, SwarmCommand};
use shared::{
    logging,
    network::{
        aodv, behaviour::PeerBehaviourEvent, build_swarm, initialize_swarm, messages::NetworkMessage,
        publish_message, NetworkConfig, PeerSwarm, ReactiveRouter, RouterAction, RouterEvent,
        VisualizationEvent, XorDistance,
    },
};
use tokio::{net::TcpListener, sync::mpsc};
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
    let bootstrap_peers = initialize_swarm(&mut swarm, &args.network).await?;

    // Create reactive router
    let mut router = ReactiveRouter::new(
        local,
        args.network.k_bucket_size,
        args.network.graduation_config(),
    );

    // Store bootstrap peers in router (not dialed yet - lazy!)
    for bp in bootstrap_peers {
        router.add_bootstrap(bp.peer_id, bp.addr);
    }

    let (tx, rx) = mpsc::channel::<SwarmCommand>(32);
    let state = AppState::new(local, tx, args.network.topic.clone());
    info!(peer_id = %local, "initialized");

    let swarm_task = run_swarm(swarm, router, state.clone(), rx, args.network.topic.clone()).fuse();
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

async fn run_http(
    state: AppState,
    addr: std::net::SocketAddr,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    info!(addr = %addr, "HTTP listening");
    serve(TcpListener::bind(addr).await?, create_router(state)).await?;
    Ok(())
}

async fn run_swarm(
    mut swarm: PeerSwarm,
    mut router: ReactiveRouter,
    state: AppState,
    mut rx: mpsc::Receiver<SwarmCommand>,
    topic: String,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let local = *swarm.local_peer_id();

    loop {
        select! {
            cmd = rx.recv().fuse() => match cmd {
                Some(SwarmCommand::Publish(data)) => match publish_message(&mut swarm, &topic, data) {
                    Ok(id) => info!(msg_id = %id, "published"),
                    Err(e) => warn!(error = %e, "publish failed"),
                },
                Some(SwarmCommand::Dial(addr)) => match swarm.dial(addr.clone()) {
                    Ok(_) => info!(addr = %addr, "dialing"),
                    Err(e) => warn!(addr = %addr, error = %e, "dial failed"),
                },
                Some(SwarmCommand::SendRoutedMessage { destination, payload }) => {
                    // Send via reactive router
                    let actions = router.handle_event(RouterEvent::SendMessage { destination, payload });
                    execute_actions(&mut swarm, &state, &actions).await;
                },
                None => break,
            },
            event = swarm.select_next_some() => {
                handle_swarm_event(&mut swarm, &mut router, &state, local, event).await;
                // Opportunistically check for expired pending messages
                execute_actions(&mut swarm, &state, &router.expire_pending_messages()).await;
            },
        }
    }
    Ok(())
}

/// Execute router actions on the swarm.
async fn execute_actions(swarm: &mut PeerSwarm, state: &AppState, actions: &[RouterAction]) {
    for action in actions {
        match action {
            RouterAction::SendDirect { to, message } => {
                swarm.behaviour_mut().aodv.send_message(*to, message.clone());
                debug!(to = %to, "sent direct message");
            }
            RouterAction::Flood { message, exclude } => {
                let peers: Vec<_> = swarm
                    .behaviour()
                    .aodv
                    .peers()
                    .iter()
                    .filter(|p| !exclude.contains(p))
                    .copied()
                    .collect();
                for peer in peers {
                    swarm.behaviour_mut().aodv.send_message(peer, message.clone());
                }
                debug!(count = swarm.behaviour().aodv.peers().len(), "flooded message");
            }
            RouterAction::Dial { peer_id, addr } => {
                if let Err(e) = swarm.dial(addr.clone()) {
                    warn!(peer = %peer_id, addr = %addr, error = %e, "dial failed");
                } else {
                    info!(peer = %peer_id, addr = %addr, "dialing bootstrap");
                }
            }
            RouterAction::Graduate { peer_id } => {
                let dist = XorDistance::between(swarm.local_peer_id(), peer_id);
                state
                    .log_event(VisualizationEvent::peer_pruned(
                        &peer_id.to_string(),
                        "graduated (far peer)",
                        &dist.to_hex(),
                    ))
                    .await;
                let _ = swarm.disconnect_peer_id(*peer_id);
                info!(peer = %peer_id, "graduated");
            }
            RouterAction::DeliverLocal {
                source,
                message_id,
                payload,
                hops,
            } => {
                info!(
                    from = %source,
                    msg_id = message_id,
                    hops,
                    size = payload.len(),
                    "[routed] {}",
                    String::from_utf8_lossy(&payload[..payload.len().min(256)])
                );
                state
                    .log_event(VisualizationEvent::routed_message_received(
                        &source.to_string(),
                        *message_id,
                        *hops,
                        payload.len(),
                    ))
                    .await;
            }
            RouterAction::RoutingFailed {
                message_id,
                destination,
                reason,
            } => {
                warn!(msg_id = message_id, dest = %destination, %reason, "routing failed");
                state
                    .log_event(VisualizationEvent::routed_message_failed(
                        *message_id,
                        &destination.to_string(),
                        reason,
                    ))
                    .await;
            }
        }
    }
}

async fn handle_swarm_event(
    swarm: &mut PeerSwarm,
    router: &mut ReactiveRouter,
    state: &AppState,
    local: PeerId,
    event: SwarmEvent<PeerBehaviourEvent>,
) {
    match event {
        SwarmEvent::NewListenAddr { address, .. } => {
            let addr = address
                .clone()
                .with(libp2p::multiaddr::Protocol::P2p(local));
            info!(addr = %addr, "listening");
            state.listen_addrs.write().await.push(address);
            state
                .log_event(VisualizationEvent::node_start(
                    &local.to_string(),
                    vec![addr.to_string()],
                ))
                .await;
        }
        SwarmEvent::ConnectionEstablished { peer_id, endpoint, .. } => {
            let addr = endpoint.get_remote_address();
            let dist = XorDistance::between(&local, &peer_id);

            // Update router
            let actions = router.handle_event(RouterEvent::ConnectionEstablished {
                peer_id,
                addresses: vec![addr.clone()],
            });

            // Sync peer tracker for API
            state.add_peer(peer_id, vec![addr.clone()]).await;

            let total = router.peer_count();
            state
                .log_event(VisualizationEvent::peer_connected(
                    &peer_id.to_string(),
                    &addr.to_string(),
                    &dist.to_hex(),
                    total,
                ))
                .await;
            swarm.behaviour_mut().gossipsub.add_explicit_peer(&peer_id);
            debug!(peer = %peer_id, total, "connected");

            // Execute any router actions (e.g., graduation, self-lookup)
            execute_actions(swarm, state, &actions).await;
        }
        SwarmEvent::ConnectionClosed { peer_id, cause, .. } => {
            // Update router
            let actions = router.handle_event(RouterEvent::ConnectionClosed { peer_id });

            // Sync peer tracker for API
            state.remove_peer(&peer_id).await;

            let total = router.peer_count();
            state
                .log_event(VisualizationEvent::peer_disconnected(
                    &peer_id.to_string(),
                    cause.as_ref().map(|e| e.to_string()),
                    total,
                ))
                .await;
            debug!(peer = %peer_id, "disconnected");

            // Execute any router actions (e.g., RERR)
            execute_actions(swarm, state, &actions).await;
        }
        SwarmEvent::Behaviour(ev) => {
            handle_behaviour(swarm, router, state, ev).await;
        }
        SwarmEvent::OutgoingConnectionError {
            peer_id: Some(p),
            error,
            ..
        } => {
            warn!(peer = %p, error = %error, "dial failed");
        }
        SwarmEvent::IncomingConnectionError { error, .. } => {
            warn!(error = %error, "incoming failed");
        }
        _ => {}
    }
}

async fn handle_behaviour(
    swarm: &mut PeerSwarm,
    router: &mut ReactiveRouter,
    state: &AppState,
    event: PeerBehaviourEvent,
) {
    match event {
        // AODV message handling
        PeerBehaviourEvent::Aodv(aodv::Event::MessageReceived { from, message }) => {
            let actions = router.handle_event(RouterEvent::MessageReceived { from, message });
            execute_actions(swarm, state, &actions).await;

            // Log forwarding for visualization
            for action in &actions {
                if let RouterAction::SendDirect {
                    to,
                    message: NetworkMessage::Data(data),
                } = action
                {
                    state
                        .log_event(VisualizationEvent::routed_message_forwarded(
                            data.id,
                            &to.to_string(),
                            data.hop_count,
                        ))
                        .await;
                }
            }
        }
        PeerBehaviourEvent::Aodv(aodv::Event::SendFailed { to, error }) => {
            warn!(peer = %to, error = %error, "send failed");
        }
        PeerBehaviourEvent::Aodv(aodv::Event::PeerConnected(_)) => {
            // Already handled by SwarmEvent::ConnectionEstablished
        }
        PeerBehaviourEvent::Aodv(aodv::Event::PeerDisconnected(_)) => {
            // Already handled by SwarmEvent::ConnectionClosed
        }

        // mDNS discovery
        PeerBehaviourEvent::Mdns(mdns::Event::Discovered(peers)) => {
            for (id, addr) in peers {
                if let Err(e) = swarm.dial(addr.clone()) {
                    debug!(peer = %id, error = %e, "mdns dial failed");
                }
            }
        }
        PeerBehaviourEvent::Mdns(mdns::Event::Expired(_)) => {}

        // GossipSub messages
        PeerBehaviourEvent::Gossipsub(gossipsub::Event::Message {
            message_id,
            message,
            ..
        }) => {
            let src = message.source.map(|p| p.to_string());
            info!(
                from = %src.as_deref().unwrap_or("?"),
                topic = %message.topic,
                "[msg] {}",
                String::from_utf8_lossy(&message.data)
            );
            state
                .log_event(VisualizationEvent::gossipsub_message(
                    &message.topic.to_string(),
                    src,
                    &message_id.to_string(),
                    message.data.len(),
                ))
                .await;
        }
        PeerBehaviourEvent::Gossipsub(_) => {}

        // Identify - learn peer addresses
        PeerBehaviourEvent::Identify(identify::Event::Received { peer_id, info, .. }) => {
            // Update router with new addresses
            if !info.listen_addrs.is_empty() {
                debug!(peer = %peer_id, addrs = ?info.listen_addrs.len(), "learned addresses");
            }
        }
        PeerBehaviourEvent::Identify(_) => {}

        // Relay events
        PeerBehaviourEvent::RelayServer(relay::Event::ReservationReqAccepted {
            src_peer_id,
            ..
        }) => {
            state
                .log_event(VisualizationEvent::relay_reservation(&src_peer_id.to_string()))
                .await;
            info!(peer = %src_peer_id, "relay reservation accepted");
        }
        PeerBehaviourEvent::RelayClient(relay::client::Event::ReservationReqAccepted {
            relay_peer_id,
            ..
        }) => {
            state
                .log_event(VisualizationEvent::relay_reservation(&relay_peer_id.to_string()))
                .await;
            info!(relay = %relay_peer_id, "relay reservation accepted");
        }
        PeerBehaviourEvent::RelayClient(relay::client::Event::InboundCircuitEstablished {
            src_peer_id,
            ..
        }) => {
            state
                .log_event(VisualizationEvent::relay_circuit(
                    "inbound",
                    &src_peer_id.to_string(),
                ))
                .await;
            info!(peer = %src_peer_id, "inbound relay circuit");
        }
        PeerBehaviourEvent::RelayClient(relay::client::Event::OutboundCircuitEstablished {
            relay_peer_id,
            ..
        }) => {
            state
                .log_event(VisualizationEvent::relay_circuit(
                    &relay_peer_id.to_string(),
                    "outbound",
                ))
                .await;
            info!(relay = %relay_peer_id, "outbound relay circuit");
        }
        PeerBehaviourEvent::RelayServer(_) => {}

        // DCUtR hole punching
        PeerBehaviourEvent::Dcutr(dcutr::Event {
            remote_peer_id,
            result: Ok(_),
        }) => {
            state
                .log_event(VisualizationEvent::direct_upgrade(&remote_peer_id.to_string()))
                .await;
            info!(peer = %remote_peer_id, "hole punch succeeded");
        }
        PeerBehaviourEvent::Dcutr(dcutr::Event {
            remote_peer_id,
            result: Err(ref e),
        }) => {
            state
                .log_event(VisualizationEvent::hole_punch_failed(
                    &remote_peer_id.to_string(),
                    &format!("{e:?}"),
                ))
                .await;
            warn!(peer = %remote_peer_id, error = ?e, "hole punch failed");
        }

        // AutoNAT
        PeerBehaviourEvent::Autonat(autonat::Event::StatusChanged { old, new }) => {
            state
                .log_event(VisualizationEvent::nat_changed(
                    &format!("{old:?}"),
                    &format!("{new:?}"),
                ))
                .await;
            info!(?old, ?new, "NAT status changed");
            if let autonat::NatStatus::Public(ref addr) = new {
                swarm.add_external_address(addr.clone());
                state
                    .log_event(VisualizationEvent::external_address(
                        &addr.to_string(),
                        "autonat",
                    ))
                    .await;
            }
        }
        PeerBehaviourEvent::Autonat(_) => {}

        // Ping
        PeerBehaviourEvent::Ping(ping::Event {
            peer,
            result: Err(e),
            ..
        }) => {
            warn!(peer = %peer, error = %e, "ping failed");
        }
        PeerBehaviourEvent::Ping(_) => {}

        // Connection limits
        PeerBehaviourEvent::ConnectionLimits(_) => {}
    }
}
