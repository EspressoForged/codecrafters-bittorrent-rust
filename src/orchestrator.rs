use std::{net::SocketAddr, path::PathBuf};

use anyhow::{anyhow, Context, Result};
use serde_bencode::value::Value as BencodeValue;
use serde_json::Value as JsonValue;
use sha1::{Digest, Sha1};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};
use tracing::info;

use crate::{
    cli::{Cli, Command, Config},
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

/// The main entry point for the library.
pub async fn run_client(cli: Cli) -> Result<()> {
    let config = Config::from(cli);
    let mut orchestrator = Orchestrator::new(config);
    orchestrator.run().await?;
    Ok(())
}
