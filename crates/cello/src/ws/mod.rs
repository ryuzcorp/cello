//! WebSocket client, framing messages, and cell socket registry.

pub use cello_net::ws_client as client;
pub mod message;
pub mod registry;
