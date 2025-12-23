//! HTTP API module for peer node control and metrics.

mod error;
mod routes;
mod state;

pub use error::ApiError;
pub use routes::create_router;
pub use state::{AppState, EventLog, PeerState, SwarmCommand};
