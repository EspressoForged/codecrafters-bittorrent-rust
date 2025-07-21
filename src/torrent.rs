use std::net::{Ipv4Addr, SocketAddr};

use anyhow::{anyhow, Result};
use bytes::Buf;
use serde::Deserialize;

// Data structure to represent the `info` dictionary in a .torrent file.
#[derive(Debug, Deserialize)]
pub struct TorrentInfo {
    /// The suggested name of the file.
    #[allow(dead_code)] // Supress warnings, for now.
    pub name: String,
    /// The length of the file in bytes.
    pub length: usize,
    /// The number of bytes in each piece.
    #[serde(rename = "piece length")]
    pub piece_length: usize,
    /// A string consisting of the concatenation of all 20-byte SHA-1 hashes of each piece.
    #[serde(with = "serde_bytes")]
    pub pieces: Vec<u8>,
}

// Data structure to represent the top-level bencoded dictionary of a .torrent file.
#[derive(Debug, Deserialize)]
pub struct TorrentMetadata {
    /// The URL of the tracker.
    pub announce: String,
    /// A dictionary containing file-specific information.
    pub info: TorrentInfo,
}

/// Represents the Bencoded response from a tracker.
#[derive(Debug, Deserialize)]
pub struct TrackerResponse {
    /// The value of the 'peers' key is a byte string.
    #[serde(with = "serde_bytes")]
    pub peers: Vec<u8>,
}

/// Decodes the compact peer list from a tracker response.
pub fn decode_peers_compact(mut peers_bytes: &[u8]) -> Result<Vec<SocketAddr>> {
    const PEER_INFO_SIZE: usize = 6; // 4 bytes for IP, 2 bytes for port
    if peers_bytes.len() % PEER_INFO_SIZE != 0 {
        return Err(anyhow!("Received malformed peers list"));
    }

    let mut addresses = Vec::new();
    while peers_bytes.has_remaining() {
        let ip = Ipv4Addr::new(
            peers_bytes.get_u8(),
            peers_bytes.get_u8(),
            peers_bytes.get_u8(),
            peers_bytes.get_u8(),
        );
        let port = peers_bytes.get_u16();
        addresses.push(SocketAddr::new(ip.into(), port));
    }

    Ok(addresses)
}
