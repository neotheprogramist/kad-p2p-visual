//! Kademlia-routed direct messaging behaviour.

use futures::{AsyncReadExt, AsyncWriteExt};
use libp2p::{
    kad::KBucketKey,
    request_response::{self, Codec, OutboundRequestId, ProtocolSupport, ResponseChannel},
    swarm::{
        behaviour::ConnectionEstablished, ConnectionClosed, ConnectionId, FromSwarm,
        NetworkBehaviour, THandler, THandlerInEvent, THandlerOutEvent, ToSwarm,
    },
    Multiaddr, PeerId, StreamProtocol,
};
use serde::{Deserialize, Serialize};
use std::{
    collections::{hash_map::DefaultHasher, HashMap, HashSet, VecDeque},
    hash::{Hash, Hasher},
    io,
    task::{Context, Poll},
};

const PROTOCOL: StreamProtocol = StreamProtocol::new("/kad-p2p-visual/routed-msg/1.0.0");
const MAX_HOPS: u8 = 20;
const MAX_SEEN: usize = 10000;
const MAX_MESSAGE_SIZE: u64 = 65536; // 64KB
const MAX_QUEUE_SIZE: usize = 1000;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RoutedMessage {
    pub id: u64,
    pub source: PeerId,
    pub destination: PeerId,
    pub hop_count: u8,
    pub payload: Vec<u8>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum RoutedResponse { Delivered, Forwarded, Failed(String) }

#[derive(Debug)]
pub enum Event {
    MessageReceived { source: PeerId, message_id: u64, payload: Vec<u8>, hops: u8 },
    MessageForwarded { message_id: u64, next_hop: PeerId, hops: u8 },
    RoutingFailed { message_id: u64, destination: PeerId, reason: String },
}

#[derive(Debug, Clone, Default)]
pub struct MessageCodec;

impl Codec for MessageCodec {
    type Protocol = StreamProtocol;
    type Request = RoutedMessage;
    type Response = RoutedResponse;

    fn read_request<'life0, 'life1, 'life2, 'async_trait, T>(
        &'life0 mut self, _: &'life1 Self::Protocol, io: &'life2 mut T,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = io::Result<Self::Request>> + Send + 'async_trait>>
    where T: futures::AsyncRead + Unpin + Send + 'async_trait, 'life0: 'async_trait, 'life1: 'async_trait, 'life2: 'async_trait, Self: 'async_trait {
        Box::pin(async move {
            let mut buf = Vec::new();
            io.take(MAX_MESSAGE_SIZE).read_to_end(&mut buf).await?;
            if buf.len() as u64 >= MAX_MESSAGE_SIZE {
                return Err(io::Error::new(io::ErrorKind::InvalidData, "message too large"));
            }
            serde_json::from_slice(&buf).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
        })
    }

    fn read_response<'life0, 'life1, 'life2, 'async_trait, T>(
        &'life0 mut self, _: &'life1 Self::Protocol, io: &'life2 mut T,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = io::Result<Self::Response>> + Send + 'async_trait>>
    where T: futures::AsyncRead + Unpin + Send + 'async_trait, 'life0: 'async_trait, 'life1: 'async_trait, 'life2: 'async_trait, Self: 'async_trait {
        Box::pin(async move {
            let mut buf = Vec::new();
            io.take(MAX_MESSAGE_SIZE).read_to_end(&mut buf).await?;
            if buf.len() as u64 >= MAX_MESSAGE_SIZE {
                return Err(io::Error::new(io::ErrorKind::InvalidData, "response too large"));
            }
            serde_json::from_slice(&buf).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
        })
    }

    fn write_request<'life0, 'life1, 'life2, 'async_trait, T>(
        &'life0 mut self, _: &'life1 Self::Protocol, io: &'life2 mut T, req: Self::Request,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = io::Result<()>> + Send + 'async_trait>>
    where T: futures::AsyncWrite + Unpin + Send + 'async_trait, 'life0: 'async_trait, 'life1: 'async_trait, 'life2: 'async_trait, Self: 'async_trait {
        Box::pin(async move {
            let bytes = serde_json::to_vec(&req).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            if bytes.len() as u64 > MAX_MESSAGE_SIZE {
                return Err(io::Error::new(io::ErrorKind::InvalidData, "message too large"));
            }
            io.write_all(&bytes).await?;
            io.close().await
        })
    }

    fn write_response<'life0, 'life1, 'life2, 'async_trait, T>(
        &'life0 mut self, _: &'life1 Self::Protocol, io: &'life2 mut T, resp: Self::Response,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = io::Result<()>> + Send + 'async_trait>>
    where T: futures::AsyncWrite + Unpin + Send + 'async_trait, 'life0: 'async_trait, 'life1: 'async_trait, 'life2: 'async_trait, Self: 'async_trait {
        Box::pin(async move {
            io.write_all(&serde_json::to_vec(&resp).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?).await?;
            io.close().await
        })
    }
}

/// Maximum payload size for routed messages (exported for API validation).
pub const MAX_PAYLOAD_SIZE: usize = 60000; // Leave room for message envelope

pub struct Behaviour {
    local_peer_id: PeerId,
    inner: request_response::Behaviour<MessageCodec>,
    peers: HashSet<PeerId>,
    queue: VecDeque<RoutedMessage>,
    pending: HashMap<OutboundRequestId, (u64, PeerId)>,
    events: VecDeque<Event>,
    next_id: u64,
    seen: VecDeque<u64>,
}

impl Behaviour {
    pub fn new(local_peer_id: PeerId) -> Self {
        let mut hasher = DefaultHasher::new();
        local_peer_id.hash(&mut hasher);
        Self {
            local_peer_id,
            inner: request_response::Behaviour::new([(PROTOCOL, ProtocolSupport::Full)], Default::default()),
            peers: HashSet::new(),
            queue: VecDeque::new(),
            pending: HashMap::new(),
            events: VecDeque::new(),
            next_id: hasher.finish(), // Derive from peer ID to reduce collision chance
            seen: VecDeque::new(),
        }
    }

    pub fn send_message(&mut self, destination: PeerId, payload: Vec<u8>) -> Result<u64, &'static str> {
        if self.queue.len() >= MAX_QUEUE_SIZE {
            return Err("queue full");
        }
        if payload.len() > MAX_PAYLOAD_SIZE {
            return Err("payload too large");
        }
        let id = self.next_id;
        self.next_id = self.next_id.wrapping_add(1);
        self.queue.push_back(RoutedMessage { id, source: self.local_peer_id, destination, hop_count: 0, payload });
        Ok(id)
    }

    fn closest(&self, dest: &PeerId) -> Option<PeerId> {
        let dest_key = KBucketKey::from(*dest);
        // Find the peer closest to destination (not requiring closer than local)
        self.peers.iter()
            .filter(|&p| p != dest)
            .map(|p| (*p, KBucketKey::from(*p).distance(&dest_key)))
            .min_by_key(|(_, d)| *d)
            .map(|(p, _)| p)
    }

    fn forward(&mut self, msg: RoutedMessage, next: PeerId) {
        let new_hops = msg.hop_count + 1;
        let mut m = msg.clone();
        m.hop_count = new_hops;
        let req = self.inner.send_request(&next, m);
        self.pending.insert(req, (msg.id, msg.destination));
        self.events.push_back(Event::MessageForwarded { message_id: msg.id, next_hop: next, hops: new_hops });
    }

    fn process(&mut self, msg: RoutedMessage) {
        let dest = msg.destination;
        if dest == self.local_peer_id {
            self.events.push_back(Event::MessageReceived { source: msg.source, message_id: msg.id, payload: msg.payload, hops: msg.hop_count });
        } else if msg.hop_count >= MAX_HOPS {
            self.events.push_back(Event::RoutingFailed { message_id: msg.id, destination: dest, reason: "max hops".into() });
        } else if self.peers.contains(&dest) {
            self.forward(msg, dest);
        } else if let Some(next) = self.closest(&dest) {
            self.forward(msg, next);
        } else {
            self.events.push_back(Event::RoutingFailed { message_id: msg.id, destination: dest, reason: "no route".into() });
        }
    }

    fn handle(&mut self, msg: RoutedMessage, ch: ResponseChannel<RoutedResponse>) {
        // Loop detection with bounded cache
        if self.seen.contains(&msg.id) {
            if self.inner.send_response(ch, RoutedResponse::Failed("loop".into())).is_err() {
                tracing::debug!(msg_id = msg.id, "failed to send loop response");
            }
            return;
        }
        if self.seen.len() >= MAX_SEEN { self.seen.pop_front(); }
        self.seen.push_back(msg.id);

        let resp = if msg.destination == self.local_peer_id {
            self.events.push_back(Event::MessageReceived { source: msg.source, message_id: msg.id, payload: msg.payload, hops: msg.hop_count });
            RoutedResponse::Delivered
        } else if msg.hop_count >= MAX_HOPS {
            RoutedResponse::Failed("max hops".into())
        } else if self.queue.len() >= MAX_QUEUE_SIZE {
            RoutedResponse::Failed("queue full".into())
        } else {
            self.queue.push_back(msg);
            RoutedResponse::Forwarded
        };
        if self.inner.send_response(ch, resp).is_err() {
            tracing::debug!("failed to send routing response");
        }
    }
}

impl NetworkBehaviour for Behaviour {
    type ConnectionHandler = <request_response::Behaviour<MessageCodec> as NetworkBehaviour>::ConnectionHandler;
    type ToSwarm = Event;

    fn handle_established_inbound_connection(&mut self, id: ConnectionId, peer: PeerId, local: &Multiaddr, remote: &Multiaddr) -> Result<THandler<Self>, libp2p::swarm::ConnectionDenied> {
        self.inner.handle_established_inbound_connection(id, peer, local, remote)
    }

    fn handle_established_outbound_connection(&mut self, id: ConnectionId, peer: PeerId, addr: &Multiaddr, role: libp2p::core::Endpoint, port: libp2p::core::transport::PortUse) -> Result<THandler<Self>, libp2p::swarm::ConnectionDenied> {
        self.inner.handle_established_outbound_connection(id, peer, addr, role, port)
    }

    fn on_swarm_event(&mut self, event: FromSwarm) {
        match &event {
            FromSwarm::ConnectionEstablished(ConnectionEstablished { peer_id, .. }) => { self.peers.insert(*peer_id); }
            FromSwarm::ConnectionClosed(ConnectionClosed { peer_id, remaining_established: 0, .. }) => { self.peers.remove(peer_id); }
            _ => {}
        }
        self.inner.on_swarm_event(event);
    }

    fn on_connection_handler_event(&mut self, peer: PeerId, conn: ConnectionId, event: THandlerOutEvent<Self>) {
        self.inner.on_connection_handler_event(peer, conn, event);
    }

    fn poll(&mut self, cx: &mut Context<'_>) -> Poll<ToSwarm<Self::ToSwarm, THandlerInEvent<Self>>> {
        while let Some(m) = self.queue.pop_front() { self.process(m); }
        if let Some(e) = self.events.pop_front() { return Poll::Ready(ToSwarm::GenerateEvent(e)); }

        loop {
            match self.inner.poll(cx) {
                Poll::Ready(ToSwarm::GenerateEvent(e)) => match e {
                    request_response::Event::Message { message: request_response::Message::Request { request, channel, .. }, .. } => self.handle(request, channel),
                    request_response::Event::Message { message: request_response::Message::Response { request_id, response: RoutedResponse::Failed(r) }, .. } => {
                        if let Some((id, dest)) = self.pending.remove(&request_id) { self.events.push_back(Event::RoutingFailed { message_id: id, destination: dest, reason: r }); }
                    }
                    request_response::Event::OutboundFailure { request_id, error, .. } => {
                        if let Some((id, dest)) = self.pending.remove(&request_id) { self.events.push_back(Event::RoutingFailed { message_id: id, destination: dest, reason: error.to_string() }); }
                    }
                    _ => {}
                },
                Poll::Ready(other) => return Poll::Ready(other.map_out(|_| unreachable!())),
                Poll::Pending => break,
            }
        }
        if let Some(e) = self.events.pop_front() { return Poll::Ready(ToSwarm::GenerateEvent(e)); }
        Poll::Pending
    }
}
