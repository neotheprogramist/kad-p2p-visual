//! AODV protocol behaviour using libp2p request-response.

use futures::{AsyncReadExt, AsyncWriteExt};
use libp2p::{
    request_response::{self, Codec, ProtocolSupport, ResponseChannel},
    swarm::{
        behaviour::ConnectionEstablished, ConnectionClosed, ConnectionId, FromSwarm,
        NetworkBehaviour, THandler, THandlerInEvent, THandlerOutEvent, ToSwarm,
    },
    Multiaddr, PeerId, StreamProtocol,
};
use std::{collections::HashSet, io, task::{Context, Poll}};

use super::messages::{NetworkMessage, NetworkResponse, PROTOCOL_NAME};

const MAX_MSG_SIZE: u64 = 65536;

/// Codec for AODV network messages.
#[derive(Debug, Clone, Default)]
pub struct AodvCodec;

impl Codec for AodvCodec {
    type Protocol = StreamProtocol;
    type Request = NetworkMessage;
    type Response = NetworkResponse;

    fn read_request<'life0, 'life1, 'life2, 'async_trait, T>(
        &'life0 mut self, _: &'life1 Self::Protocol, io: &'life2 mut T,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = io::Result<Self::Request>> + Send + 'async_trait>>
    where T: futures::AsyncRead + Unpin + Send, 'life0: 'async_trait, 'life1: 'async_trait, 'life2: 'async_trait, Self: 'async_trait {
        Box::pin(async move {
            let mut buf = Vec::new();
            io.take(MAX_MSG_SIZE).read_to_end(&mut buf).await?;
            serde_json::from_slice(&buf).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
        })
    }

    fn read_response<'life0, 'life1, 'life2, 'async_trait, T>(
        &'life0 mut self, _: &'life1 Self::Protocol, io: &'life2 mut T,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = io::Result<Self::Response>> + Send + 'async_trait>>
    where T: futures::AsyncRead + Unpin + Send, 'life0: 'async_trait, 'life1: 'async_trait, 'life2: 'async_trait, Self: 'async_trait {
        Box::pin(async move {
            let mut buf = Vec::new();
            io.take(MAX_MSG_SIZE).read_to_end(&mut buf).await?;
            serde_json::from_slice(&buf).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
        })
    }

    fn write_request<'life0, 'life1, 'life2, 'async_trait, T>(
        &'life0 mut self, _: &'life1 Self::Protocol, io: &'life2 mut T, req: Self::Request,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = io::Result<()>> + Send + 'async_trait>>
    where T: futures::AsyncWrite + Unpin + Send, 'life0: 'async_trait, 'life1: 'async_trait, 'life2: 'async_trait, Self: 'async_trait {
        Box::pin(async move {
            io.write_all(&serde_json::to_vec(&req).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?).await?;
            io.close().await
        })
    }

    fn write_response<'life0, 'life1, 'life2, 'async_trait, T>(
        &'life0 mut self, _: &'life1 Self::Protocol, io: &'life2 mut T, resp: Self::Response,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = io::Result<()>> + Send + 'async_trait>>
    where T: futures::AsyncWrite + Unpin + Send, 'life0: 'async_trait, 'life1: 'async_trait, 'life2: 'async_trait, Self: 'async_trait {
        Box::pin(async move {
            io.write_all(&serde_json::to_vec(&resp).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?).await?;
            io.close().await
        })
    }
}

/// Events emitted by the AODV behaviour.
#[derive(Debug)]
pub enum Event {
    MessageReceived { from: PeerId, message: NetworkMessage },
    SendFailed { to: PeerId, error: String },
    PeerConnected(PeerId),
    PeerDisconnected(PeerId),
}

/// AODV network behaviour.
pub struct Behaviour {
    inner: request_response::Behaviour<AodvCodec>,
    peers: HashSet<PeerId>,
    pending_event: Option<Event>,
    pending_response: Option<(ResponseChannel<NetworkResponse>, NetworkResponse)>,
}

impl Behaviour {
    pub fn new() -> Self {
        Self {
            inner: request_response::Behaviour::new(
                [(StreamProtocol::new(PROTOCOL_NAME), ProtocolSupport::Full)],
                Default::default(),
            ),
            peers: HashSet::new(),
            pending_event: None,
            pending_response: None,
        }
    }

    pub fn send_message(&mut self, to: PeerId, message: NetworkMessage) {
        self.inner.send_request(&to, message);
    }

    pub fn peers(&self) -> &HashSet<PeerId> { &self.peers }
}

impl Default for Behaviour {
    fn default() -> Self { Self::new() }
}

impl NetworkBehaviour for Behaviour {
    type ConnectionHandler = <request_response::Behaviour<AodvCodec> as NetworkBehaviour>::ConnectionHandler;
    type ToSwarm = Event;

    fn handle_established_inbound_connection(&mut self, id: ConnectionId, peer: PeerId, local: &Multiaddr, remote: &Multiaddr) -> Result<THandler<Self>, libp2p::swarm::ConnectionDenied> {
        self.inner.handle_established_inbound_connection(id, peer, local, remote)
    }

    fn handle_established_outbound_connection(&mut self, id: ConnectionId, peer: PeerId, addr: &Multiaddr, role: libp2p::core::Endpoint, port: libp2p::core::transport::PortUse) -> Result<THandler<Self>, libp2p::swarm::ConnectionDenied> {
        self.inner.handle_established_outbound_connection(id, peer, addr, role, port)
    }

    fn on_swarm_event(&mut self, event: FromSwarm) {
        match &event {
            FromSwarm::ConnectionEstablished(ConnectionEstablished { peer_id, .. }) => {
                if self.peers.insert(*peer_id) {
                    self.pending_event = Some(Event::PeerConnected(*peer_id));
                }
            }
            FromSwarm::ConnectionClosed(ConnectionClosed { peer_id, remaining_established: 0, .. }) => {
                if self.peers.remove(peer_id) {
                    self.pending_event = Some(Event::PeerDisconnected(*peer_id));
                }
            }
            _ => {}
        }
        self.inner.on_swarm_event(event);
    }

    fn on_connection_handler_event(&mut self, peer: PeerId, conn: ConnectionId, event: THandlerOutEvent<Self>) {
        self.inner.on_connection_handler_event(peer, conn, event);
    }

    fn poll(&mut self, cx: &mut Context<'_>) -> Poll<ToSwarm<Self::ToSwarm, THandlerInEvent<Self>>> {
        // Send pending response
        if let Some((ch, resp)) = self.pending_response.take() {
            let _ = self.inner.send_response(ch, resp);
        }

        // Emit pending event
        if let Some(event) = self.pending_event.take() {
            return Poll::Ready(ToSwarm::GenerateEvent(event));
        }

        // Poll inner
        loop {
            match self.inner.poll(cx) {
                Poll::Ready(ToSwarm::GenerateEvent(e)) => match e {
                    request_response::Event::Message { peer, message: request_response::Message::Request { request, channel, .. }, .. } => {
                        self.pending_response = Some((channel, NetworkResponse::Accepted));
                        return Poll::Ready(ToSwarm::GenerateEvent(Event::MessageReceived { from: peer, message: request }));
                    }
                    request_response::Event::OutboundFailure { peer, error, .. } => {
                        return Poll::Ready(ToSwarm::GenerateEvent(Event::SendFailed { to: peer, error: error.to_string() }));
                    }
                    _ => {}
                },
                Poll::Ready(other) => return Poll::Ready(other.map_out(|_| unreachable!())),
                Poll::Pending => return Poll::Pending,
            }
        }
    }
}
