use std::{net::SocketAddr, path::PathBuf};

use anyhow::{anyhow, Context, Result};
use futures::{SinkExt, stream::StreamExt};
use serde_bencode::value::Value as BencodeValue;
use serde_json::Value as JsonValue;
use sha1::{Digest, Sha1};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};
use tokio_util::codec::Framed;
use tracing::{info, warn};

use crate::{
    cli::{Cli, Command, Config},
    pwp::{BitTorrentCodec, PeerMessage},
    torrent::{decode_peers_compact, TorrentMetadata, TrackerResponse},
    utils::hex,
};

/// The Orchestrator is the "brains" of the client, responsible for managing
/// services and executing the logic for the requested command.
pub struct Orchestrator {
    config: Config,
}

/// Converts a `serde_bencode::Value` into a `serde_json::Value`.
/// This is necessary because Bencode strings are raw bytes, while JSON strings must be UTF-8.
fn bencode_to_json_value(bencode_value: BencodeValue) -> Result<JsonValue> {
    match bencode_value {
        BencodeValue::Bytes(b) => {
            // Attempt to convert the byte string to a UTF-8 string
            let s = String::from_utf8(b).context("Bencoded string is not valid UTF-8")?;
            Ok(JsonValue::String(s))
        }
        BencodeValue::Int(i) => Ok(JsonValue::Number(i.into())),
        BencodeValue::List(l) => {
            let json_list: Result<Vec<JsonValue>> =
                l.into_iter().map(bencode_to_json_value).collect();
            Ok(JsonValue::Array(json_list?))
        }
        BencodeValue::Dict(d) => {
            let mut json_map = serde_json::Map::new();
            for (key_bytes, val) in d {
                let key_str = String::from_utf8(key_bytes)
                    .context("Bencoded dictionary key is not valid UTF-8")?;
                let val_json = bencode_to_json_value(val)?;
                json_map.insert(key_str, val_json);
            }
            Ok(JsonValue::Object(json_map))
        }
    }
}

impl Orchestrator {
    /// Creates a new Orchestrator from the given configuration.
    pub fn new(config: Config) -> Self {
        Self { config }
    }

    /// The main entry point for the Orchestrator. It runs the logic for the
    /// configured command.
    pub async fn run(&mut self) -> Result<()> {
        info!("Orchestrator started.");

        match &self.config.command {
            Command::Decode { value } => self.handle_decode_command(value)?,
            Command::Info { path } => self.handle_info_command(path)?,
            Command::Peers { path } => self.handle_peers_command(path).await?,
            Command::Handshake { path, peer_addr } => {
                self.handle_handshake_command(path, *peer_addr).await?
            }
            Command::DownloadPiece {
                output,
                path,
                piece_index,
            } => {
                self.handle_download_piece_command(output, path, *piece_index)
                    .await?
            }
            Command::Download {
                output,
                path,
            } => { unimplemented!() }
            Command::MagnetParse {
                magnet_link,
            } => { unimplemented!() }
            Command::MagnetHandshake {
                magnet_link,
            } => { unimplemented!() }
            Command::MagnetInfo {
                magnet_link,
            } => { unimplemented!() }
            Command::MagnetDownloadPiece {
                output,
                magnet_link,
                piece_index,
            } => { unimplemented!() }
            Command::MagnetDownload {
                output,
                magnet_link,
            } => { unimplemented!() }
        }

        info!("Orchestrator shutting down.");
        Ok(())
    }

    /// Handles the logic for the `decode` command.
    fn handle_decode_command(&self, value: &str) -> Result<()> {
        let bencode_value: BencodeValue = serde_bencode::from_bytes(value.as_bytes())?;
        let json_value = bencode_to_json_value(bencode_value)?;
        let json_output = serde_json::to_string(&json_value)?;
        println!("{json_output}");
        Ok(())
    }

    /// Handles the logic for the `info` command.
    fn handle_info_command(&self, path: &PathBuf) -> Result<()> {
        let torrent_bytes = std::fs::read(path)?;

        // Pass 1: Get Info Hash
        let bencode_value: BencodeValue = serde_bencode::from_bytes(&torrent_bytes)?;
        let info_dict = if let BencodeValue::Dict(mut dict) = bencode_value {
            dict.remove("info".as_bytes())
                .ok_or_else(|| anyhow!("'.torrent' file missing 'info' dictionary"))?
        } else {
            return Err(anyhow!("Expected top-level dictionary in .torrent file"));
        };
        let info_bytes = serde_bencode::to_bytes(&info_dict)?;
        let mut hasher = Sha1::new();
        hasher.update(&info_bytes);
        let info_hash = hasher.finalize();

        // Pass 2: Get Full Metadata
        let metadata: TorrentMetadata = serde_bencode::from_bytes(&torrent_bytes)?;

        // Output
        println!("Tracker URL: {}", metadata.announce);
        println!("Length: {}", metadata.info.length);
        println!("Info Hash: {}", hex::encode(info_hash));
        println!("Piece Length: {}", metadata.info.piece_length);
        println!("Piece Hashes:");
        for chunk in metadata.info.pieces.chunks(20) {
            println!("{}", hex::encode(chunk));
        }

        Ok(())
    }

    /// Handles the logic for the `peers` command.
    async fn handle_peers_command(&self, path: &PathBuf) -> Result<()> {
        let (metadata, info_hash) = parse_torrent_file(path)?;
        let peer_id = generate_peer_id();

        let tracker_url = build_tracker_url(
            &metadata.announce,
            &info_hash,
            &peer_id,
            metadata.info.length,
        )?;

        let response = reqwest::get(tracker_url).await?;
        let response_bytes = response.bytes().await?;
        let tracker_info: TrackerResponse = serde_bencode::from_bytes(&response_bytes)
            .with_context(|| "Failed to parse tracker response")?;

        let peer_addrs = decode_peers_compact(&tracker_info.peers)?;

        for addr in peer_addrs {
            println!("{addr}");
        }

        Ok(())
    }

    /// Handles the logic for the `handshake` command.
    async fn handle_handshake_command(&self, path: &PathBuf, peer_addr: SocketAddr) -> Result<()> {
        let (_, info_hash) = parse_torrent_file(path)?;
        let peer_id = generate_peer_id();

        // Establish TCP connection
        let mut stream = TcpStream::connect(peer_addr).await?;

        // Construct handshake message
        let mut handshake_msg = Vec::with_capacity(68);
        handshake_msg.push(19); // pstrlen
        handshake_msg.extend_from_slice(b"BitTorrent protocol"); // pstr
        handshake_msg.extend_from_slice(&[0; 8]); // reserved bytes
        handshake_msg.extend_from_slice(&info_hash);
        handshake_msg.extend_from_slice(&peer_id);

        // Send handshake
        stream.write_all(&handshake_msg).await?;

        // Receive handshake response
        let mut response_buffer = [0u8; 68];
        stream.read_exact(&mut response_buffer).await?;

        // Validate info hash
        let response_info_hash = &response_buffer[28..48];
        if response_info_hash != info_hash {
            return Err(anyhow!(
                "Peer returned different info hash. Expected {}, got {}",
                hex::encode(info_hash),
                hex::encode(response_info_hash)
            ));
        }

        // Extract and print peer ID
        let response_peer_id = &response_buffer[48..68];
        println!("Peer ID: {}", hex::encode(response_peer_id));

        Ok(())
    }

    /// Handles the logic for the `download_piece` command.
    /// Handles the logic for the `download_piece` command.
    async fn handle_download_piece_command(
        &self,
        output_path: &PathBuf,
        torrent_path: &PathBuf,
        piece_index: usize,
    ) -> Result<()> {
        let (metadata, info_hash) = parse_torrent_file(torrent_path)?;
        let peer_id = generate_peer_id();

        let tracker_url = build_tracker_url(
            &metadata.announce,
            &info_hash,
            &peer_id,
            metadata.info.length,
        )?;
        let response_bytes = reqwest::get(tracker_url).await?.bytes().await?;
        let tracker_info: TrackerResponse = serde_bencode::from_bytes(&response_bytes)?;
        let peers = decode_peers_compact(&tracker_info.peers)?;

        for peer_addr in peers {
            info!("Trying peer: {peer_addr}");

            // The download logic is now inside a separate function.
            // We use a `match` to check if it succeeded.
            match download_from_peer(peer_addr, &info_hash, &peer_id, &metadata, piece_index).await {
                Ok(piece_data) => {
                    // Success! Write the file and exit the loop.
                    std::fs::write(output_path, &piece_data)?;
                    info!("Piece {piece_index} downloaded to {}", output_path.display());
                    return Ok(()); // Return success from the main handler
                }
                Err(e) => {
                    // This peer failed, log it and the loop will try the next one.
                    warn!("Failed to download from peer {peer_addr}: {e}. Trying next peer.");
                }
            }
        }

        // If the loop finishes without returning Ok, it means all peers failed.
        Err(anyhow!("All peers failed."))
    }
    
}

/// A helper to parse torrent metadata and calculate the info hash.
fn parse_torrent_file(path: &PathBuf) -> Result<(TorrentMetadata, [u8; 20])> {
    let torrent_bytes = std::fs::read(path)?;
    let bencode_value: BencodeValue = serde_bencode::from_bytes(&torrent_bytes)?;
    let info_dict = if let BencodeValue::Dict(mut dict) = bencode_value.clone() {
        dict.remove("info".as_bytes())
            .ok_or_else(|| anyhow!("'.torrent' file missing 'info' dictionary"))?
    } else {
        return Err(anyhow!("Expected top-level dictionary in .torrent file"));
    };
    let info_bytes = serde_bencode::to_bytes(&info_dict)?;
    let mut hasher = Sha1::new();
    hasher.update(&info_bytes);
    let info_hash = hasher.finalize().into();
    let metadata: TorrentMetadata = serde_bencode::from_bytes(&torrent_bytes)?;
    Ok((metadata, info_hash))
}

/// Generates a 20-byte peer ID.
fn generate_peer_id() -> [u8; 20] {
    // For the test suite, a fixed ID is fine as long as it's not trivial.
    let mut id = [0u8; 20];
    id[..8].copy_from_slice(b"-CR0001-");
    id[8..].copy_from_slice(&[b'0'; 12]);
    id
}

/// A new helper to build the handshake message.
fn build_handshake_message(info_hash: &[u8; 20], peer_id: &[u8; 20]) -> Vec<u8> {
    let mut msg = Vec::with_capacity(68);
    msg.push(19); // pstrlen
    msg.extend_from_slice(b"BitTorrent protocol"); // pstr
    msg.extend_from_slice(&[0; 8]); // reserved bytes
    msg.extend_from_slice(info_hash);
    msg.extend_from_slice(peer_id);
    msg
}

/// Builds the full tracker URL with URL-encoded parameters.
fn build_tracker_url(
    base: &str,
    info_hash: &[u8; 20],
    peer_id: &[u8; 20],
    length: usize,
) -> Result<String> {
    // Manually percent-encode the byte strings.
    let info_hash_encoded = info_hash
        .iter()
        .map(|&b| format!("%{b:02x}"))
        .collect::<String>();
    let peer_id_encoded = peer_id
        .iter()
        .map(|&b| format!("%{b:02x}"))
        .collect::<String>();

    // Use serde_urlencoded for the string parameters.
    let params = serde_urlencoded::to_string([
        ("port", "6881"),
        ("uploaded", "0"),
        ("downloaded", "0"),
        ("left", &length.to_string()),
        ("compact", "1"),
    ])?;

    // Combine them manually.
    Ok(format!(
        "{base}?info_hash={info_hash_encoded}&peer_id={peer_id_encoded}&{params}"
    ))
}

/// This new helper function contains the logic to download a piece from a *single* peer.
/// It returns a Result, allowing the caller to retry with a different peer if it fails.
async fn download_from_peer(
    peer_addr: SocketAddr,
    info_hash: &[u8; 20],
    peer_id: &[u8; 20],
    metadata: &TorrentMetadata,
    piece_index: usize,
) -> Result<Vec<u8>> {
    let mut stream = TcpStream::connect(peer_addr).await?;
    let handshake_msg = build_handshake_message(info_hash, peer_id);
    stream.write_all(&handshake_msg).await?;
    let mut response_buffer = [0u8; 68];
    stream.read_exact(&mut response_buffer).await?;
    // Add validation!
    if &response_buffer[28..48] != info_hash {
        return Err(anyhow!("Handshake info hash mismatch"));
    }

    let mut framed = Framed::new(stream, BitTorrentCodec);

    // Expect a bitfield message, but be prepared for other messages like KeepAlive.
    let peer_bitfield = loop {
        match framed.next().await.ok_or_else(|| anyhow!("Peer disconnected before sending bitfield"))?? {
            PeerMessage::Bitfield(bytes) => break bytes,
            PeerMessage::KeepAlive => continue, // Ignore keep-alives and wait for bitfield
            other => return Err(anyhow!("Expected bitfield, got {other:?}")),
        }
    };
    
    // Check if the peer has the piece we want.
    let piece_byte_index = piece_index / 8;
    let piece_bit_index = 7 - (piece_index % 8);
    if (peer_bitfield[piece_byte_index] >> piece_bit_index) & 1 == 0 {
        return Err(anyhow!("Peer does not have piece {piece_index}"));
    }
    
    framed.send(PeerMessage::Interested).await?;

    let unchoke_msg = framed.next().await.ok_or_else(|| anyhow!("Peer did not send unchoke"))??;
    if !matches!(unchoke_msg, PeerMessage::Unchoke) {
        return Err(anyhow!("Expected unchoke message from peer, got {unchoke_msg:?}"));
    }

    const BLOCK_SIZE: u32 = 16 * 1024;
    let piece_size = if piece_index == metadata.info.pieces.chunks(20).len() - 1 {
        (metadata.info.length % metadata.info.piece_length) as u32
    } else {
        metadata.info.piece_length as u32
    };

    let mut piece_data = Vec::with_capacity(piece_size as usize);
    let mut offset = 0;
    while offset < piece_size {
        let block_size = std::cmp::min(BLOCK_SIZE, piece_size - offset);
        framed.send(PeerMessage::Request {
            index: piece_index as u32,
            begin: offset,
            length: block_size,
        }).await?;
        offset += block_size;
    }

    while piece_data.len() < piece_size as usize {
        let piece_msg = framed.next().await.ok_or_else(|| anyhow!("Peer disconnected while sending piece data"))??;
        if let PeerMessage::Piece { data, .. } = piece_msg {
            piece_data.extend_from_slice(&data);
        } else {
            return Err(anyhow!("Received unexpected message while downloading piece: {piece_msg:?}"));
        }
    }

    let mut hasher = Sha1::new();
    hasher.update(&piece_data);
    let piece_hash: [u8; 20] = hasher.finalize().into();
    let expected_hash = &metadata.info.pieces[piece_index * 20..(piece_index + 1) * 20];
    
    if piece_hash != expected_hash {
        return Err(anyhow!("Piece hash mismatch!"));
    }

    Ok(piece_data)
}

/// The main entry point for the library.
pub async fn run_client(cli: Cli) -> Result<()> {
    let config = Config::from(cli);
    let mut orchestrator = Orchestrator::new(config);
    orchestrator.run().await?;
    Ok(())
}
