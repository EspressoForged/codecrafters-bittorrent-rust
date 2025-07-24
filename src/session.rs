use crate::messages::PeerId;
use crate::torrent::TorrentMetadata;
use std::collections::HashMap;
use std::net::SocketAddr;

/// Represents the download status of a single piece.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PieceStatus {
    Needed,
    InFlight,
    Have,
}

/// Holds the live state of a connected peer.
#[derive(Debug)]
pub struct PeerState {
    pub addr: SocketAddr,
    pub bitfield: Vec<u8>,
    pub choked: bool,
}

/// Tracks the download progress of a piece that is currently "in-flight".
pub struct InFlightPiece {
    pub peer_id: PeerId,
    pub blocks_received: Vec<bool>,
    pub _block_count: usize,
    pub data: Vec<u8>,
}

/// Holds the overall state for a torrent download session.
pub struct SessionState {
    pub pieces: Vec<PieceStatus>,
    pub peers: HashMap<PeerId, PeerState>,
    pub piece_rarity: Vec<u32>,
    pub in_flight_pieces: HashMap<usize, InFlightPiece>, // piece_index -> state
    pub metadata: TorrentMetadata,
    pub _downloaded_pieces: u32,
    pub written_pieces: u32,
}
