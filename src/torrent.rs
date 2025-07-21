use serde::Deserialize;

// Data structure to represent the `info` dictionary in a .torrent file.
#[derive(Debug, Deserialize)]
pub struct TorrentInfo {
    /// The suggested name of the file.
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
