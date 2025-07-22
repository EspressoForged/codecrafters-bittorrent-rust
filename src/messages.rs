//! Defines the message types used for communication between the services.

use crate::pwp::PeerMessage;
use std::net::SocketAddr;
use tokio::sync::mpsc;

//== Newtypes for Type Safety ==//

/// A unique, opaque identifier for a connected peer session.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct PeerId(pub usize);

//== Network Service Channels & Messages ==//

/// A channel for sending commands to the Network Service.
pub type CommandTxToNetwork = mpsc::Sender<CommandToNetwork>;
/// A channel for receiving commands in the Network Service.
pub type CommandRxFromOrchestrator = mpsc::Receiver<CommandToNetwork>;

// A channel for the Storage service to report back.
pub type EventTxFromStorage = mpsc::Sender<EventFromStorage>;
pub type EventRxFromStorage = mpsc::Receiver<EventFromStorage>;

/// A channel for sending events from the Network Service to the Orchestrator.
pub type EventTxFromNetwork = mpsc::Sender<EventFromNetwork>;
/// A channel for receiving events in the Orchestrator.
pub type EventRxFromNetwork = mpsc::Receiver<EventFromNetwork>;

/// Commands that the Orchestrator can send to the Network Service.
#[derive(Debug)]
pub enum CommandToNetwork {
    /// Instructs the service to connect to a new peer.
    ConnectToPeer(SocketAddr),
    /// Sends a peer-wire protocol message to a specific connected peer.
    SendMessage(PeerId, PeerMessage),
}

// Event the Storage service can send.
#[derive(Debug)]
pub enum EventFromStorage {
    /// Confirms that a piece has been successfully written to disk.
    PieceWritten(usize), // piece_index
}

/// Events that the Network Service sends back to the Orchestrator.
#[derive(Debug)]
pub enum EventFromNetwork {
    /// A new peer has successfully completed the handshake.
    PeerConnected(PeerId, SocketAddr),
    /// A peer has disconnected.
    PeerDisconnected(PeerId),
    /// A valid peer-wire protocol message has been received from a peer.
    MessageReceived(PeerId, PeerMessage),
}

//== Storage Service Channels & Messages ==//

/// A channel for sending commands to the Storage Service.
pub type CommandTxToStorage = mpsc::Sender<CommandToStorage>;
/// A channel for receiving commands in the Storage Service.
pub type CommandRxFromOrchestratorForStorage = mpsc::Receiver<CommandToStorage>;

/// Commands that the Orchestrator can send to the Storage Service.
#[derive(Debug)]
pub enum CommandToStorage {
    /// Instructs the service to write a fully downloaded and verified piece to disk.
    WritePiece {
        /// The zero-based index of the piece.
        index: usize,
        /// The raw data of the piece.
        data: Vec<u8>,
    },
}
