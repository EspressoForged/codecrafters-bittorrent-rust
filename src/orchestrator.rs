use crate::{
    cli::{Cli, Command, Config},
    messages::{
        self, CommandToNetwork, CommandToStorage, EventFromNetwork, EventFromStorage, PeerId,
    },
    network::NetworkService,
    pwp::{BitTorrentCodec, PeerMessage},
    storage::StorageService,
    torrent::{decode_peers_compact, TorrentMetadata, TrackerResponse},
    utils::hex,
};
use anyhow::{anyhow, Context, Result};
use futures::{SinkExt, stream::StreamExt};
use serde_bencode::value::Value as BencodeValue;
use serde_json::Value as JsonValue;
use sha1::{Digest, Sha1};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    sync::mpsc,
};
use tokio_util::codec::Framed;
use tracing::{info, warn};

use bytes::{Buf, BufMut, BytesMut};
// use serde::Deserialize;
use url::Url;

//== State Management Structs ==//

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PieceStatus {
    Needed,
    InFlight,
    Have,
}

#[derive(Debug)]
#[allow(dead_code)]
struct PeerState {
    addr: SocketAddr,
    bitfield: Vec<u8>,
    choked: bool,
}

struct InFlightPiece {
    peer_id: PeerId,
    blocks_received: Vec<bool>,
    _block_count: usize,
    data: Vec<u8>,
}

struct SessionState {
    pieces: Vec<PieceStatus>,
    peers: HashMap<PeerId, PeerState>,
    piece_rarity: Vec<u32>,
    in_flight_pieces: HashMap<usize, InFlightPiece>,
    metadata: TorrentMetadata,
    _downloaded_pieces: u32,
    written_pieces: u32,
}

// A struct for parsing the extended handshake payload.
#[derive(Debug, serde::Serialize, serde::Deserialize)]
struct ExtendedHandshakePayload {
    #[serde(rename = "m")]
    message_ids: HashMap<String, i64>,
}

pub struct Orchestrator {
    config: Config,
}

impl Orchestrator {
    pub fn new(config: Config) -> Self {
        Self { config }
    }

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
            Command::Download { output, path } => self.handle_download_command(output, path).await?,
            Command::MagnetParse { magnet_link } => self.handle_magnet_parse(magnet_link)?,
            Command::MagnetHandshake { magnet_link } => self.handle_magnet_handshake(magnet_link).await?,
            _ => unimplemented!("This command is not yet implemented"),
        }

        info!("Orchestrator shutting down.");
        Ok(())
    }

    // Handler for `magnet_parse`
    fn handle_magnet_parse(&self, magnet_link: &str) -> Result<()> {
        let (info_hash, announce) = parse_magnet_link(magnet_link)?;
        println!("Info Hash: {}", hex::encode(info_hash));
        println!("Tracker URL: {announce}");
        Ok(())
    }

    // Handler for `magnet_handshake`
    async fn handle_magnet_handshake(&self, magnet_link: &str) -> Result<()> {
        let (info_hash, announce) = parse_magnet_link(magnet_link)?;
        let peer_id = generate_peer_id();

        // Use a non-zero 'left' value to indicate we are a downloader.
        let tracker_url = build_tracker_url(&announce, &info_hash, &peer_id, 1)?;
        let response_bytes = reqwest::get(tracker_url).await?.bytes().await?;
        let tracker_info: TrackerResponse = serde_bencode::from_bytes(&response_bytes)?;
        let peers = decode_peers_compact(&tracker_info.peers)?;

        let peer_addr = peers.get(0).ok_or_else(|| anyhow!("No peers found"))?;

        // Perform an EXTENDED handshake
        let mut stream = TcpStream::connect(peer_addr).await?;
        let handshake_msg = build_extended_handshake_message(&info_hash, &peer_id);
        stream.write_all(&handshake_msg).await?;
        let mut response_buffer = [0u8; 68];
        stream.read_exact(&mut response_buffer).await?;

        // Validate handshake response for extension support
        if response_buffer[28..48] != info_hash {
            return Err(anyhow::anyhow!("Handshake info hash mismatch"));
        }
        if (response_buffer[25] & 0x10) == 0 {
            return Err(anyhow::anyhow!("Peer does not support extension protocol"));
        }
        
        // Now that handshakes are exchanged, wrap the stream in the codec
        let mut framed = Framed::new(stream, BitTorrentCodec);

        // SEND our own extended handshake immediately.
        // We advertise support for `ut_metadata` and assign it message ID 1.
        let our_ext_handshake = ExtendedHandshakePayload {
            message_ids: HashMap::from([("ut_metadata".to_string(), 1)]),
        };
        let payload = serde_bencode::to_bytes(&our_ext_handshake)?;
        
        // The extended handshake payload itself has an ID of 0.
        let mut full_payload = BytesMut::with_capacity(1 + payload.len());
        full_payload.put_u8(0); // extended message ID for handshake
        full_payload.put(&payload[..]);

        framed.send(PeerMessage::Extended(full_payload.freeze())).await?;

        // NOW we can print our first line of output
        let response_peer_id = &response_buffer[48..68];
        println!("Peer ID: {}", hex::encode(response_peer_id));
        
        // And loop to receive the peer's extended handshake
        loop {
            let Some(Ok(msg)) = framed.next().await else {
                return Err(anyhow!("Peer disconnected before sending extended handshake"));
            };

            match msg {
                PeerMessage::Extended(mut payload) => {
                    // The first byte of the extended payload is the extended message ID.
                    // For an extended handshake, this should be 0.
                    let extended_msg_id = payload.get_u8();
                    if extended_msg_id == 0 {
                        // The rest of the payload is the bencoded dictionary.
                        let decoded: ExtendedHandshakePayload = serde_bencode::from_bytes(&payload)?;
                        if let Some(metadata_id) = decoded.message_ids.get("ut_metadata") {
                            println!("Peer Metadata Extension ID: {metadata_id}");
                            break; // Success
                        } else {
                            return Err(anyhow!("Peer does not support ut_metadata extension"));
                        }
                    } else {
                        info!("Ignoring non-handshake extended message with ID: {extended_msg_id}");
                    }
                }
                PeerMessage::Bitfield(_) => {
                    info!("Received bitfield before extended handshake, ignoring.");
                }
                _ => { /* Ignore other messages like KeepAlive */ }
            }
        }
        
        Ok(())
    }

    async fn handle_download_command(&self, output_path: &PathBuf, torrent_path: &PathBuf) -> Result<()> {
        let (metadata, info_hash) = parse_torrent_file(torrent_path)?;
        let peer_id = generate_peer_id();
        let num_pieces = metadata.info.pieces.len() / 20;

        let mut state = SessionState {
            pieces: vec![PieceStatus::Needed; num_pieces],
            peers: HashMap::new(),
            piece_rarity: vec![0; num_pieces],
            in_flight_pieces: HashMap::new(),
            metadata,
            _downloaded_pieces: 0,
            written_pieces: 0,
        };

        let (net_cmd_tx, net_cmd_rx) = mpsc::channel(32);
        let (net_event_tx, mut net_event_rx) = mpsc::channel(32);
        let (storage_cmd_tx, storage_cmd_rx) = mpsc::channel(32);
        let (storage_event_tx, mut storage_event_rx) = mpsc::channel(32);

        let mut network_service = NetworkService::new(net_cmd_rx, net_event_tx, info_hash, peer_id);
        tokio::spawn(async move { network_service.run().await });

        let mut storage_service = StorageService::new(
            storage_cmd_rx,
            storage_event_tx,
            output_path,
            &state.metadata,
        )
        .await?;
        tokio::spawn(async move { storage_service.run().await });

        self.run_main_loop(
            torrent_path,
            output_path,
            net_cmd_tx,
            &mut net_event_rx,
            &mut storage_event_rx,
            storage_cmd_tx,
            &mut state,
        )
        .await?;

        Ok(())
    }

    async fn run_main_loop(
        &self,
        path: &PathBuf,
        output_path: &PathBuf,
        command_tx: messages::CommandTxToNetwork,
        event_rx: &mut messages::EventRxFromNetwork,
        storage_rx: &mut messages::EventRxFromStorage,
        storage_tx: messages::CommandTxToStorage,
        state: &mut SessionState,
    ) -> Result<()> {
        info!("Starting main event loop for download.");

        let peer_addrs = self.discover_peers(path).await?;
        for peer in peer_addrs {
            command_tx.send(CommandToNetwork::ConnectToPeer(peer)).await?;
        }

        loop {
            if state.written_pieces as usize == state.pieces.len() {
                info!("Download complete!");
                println!("Downloaded {} to {}", path.display(), output_path.display());
                break;
            }

            tokio::select! {
                Some(event) = event_rx.recv() => {
                    self.handle_network_event(event, state, &command_tx, &storage_tx).await?;
                }
                Some(event) = storage_rx.recv() => {
                    self.handle_storage_event(event, state).await?;
                }
                else => { info!("All event channels closed."); break; }
            }
        }
        Ok(())
    }

    async fn handle_network_event(
        &self,
        event: EventFromNetwork,
        state: &mut SessionState,
        command_tx: &messages::CommandTxToNetwork,
        storage_tx: &messages::CommandTxToStorage,
    ) -> Result<()> {
        match event {
            EventFromNetwork::PeerConnected(id, addr) => {
                info!("Peer {id:?} connected at {addr}");
                let peer_state = PeerState {
                    addr,
                    choked: true,
                    bitfield: Vec::new(),
                };
                state.peers.insert(id, peer_state);
            }
            EventFromNetwork::MessageReceived(id, msg) => {
                self.handle_peer_message(id, msg, state, command_tx, storage_tx).await?;
            }
            EventFromNetwork::PeerDisconnected(id) => {
                info!("Peer {id:?} disconnected.");
                if let Some(peer_state) = state.peers.remove(&id) {
                    for i in 0..state.pieces.len() {
                        if peer_has_piece(&peer_state.bitfield, i) {
                            state.piece_rarity[i] -= 1;
                        }
                    }
                    for (piece_index, piece) in state.in_flight_pieces.iter() {
                        if piece.peer_id == id {
                            state.pieces[*piece_index] = PieceStatus::Needed;
                        }
                    }
                    state.in_flight_pieces.retain(|_, p| p.peer_id != id);
                    self.run_scheduler(state, command_tx).await?;
                }
            }
        }
        Ok(())
    }

    async fn handle_storage_event(
        &self,
        event: EventFromStorage,
        state: &mut SessionState,
    ) -> Result<()> {
        match event {
            EventFromStorage::PieceWritten(_piece_index) => {
                state.written_pieces += 1;
            }
        }
        Ok(())
    }

    async fn handle_peer_message(
        &self,
        peer_id: PeerId,
        msg: PeerMessage,
        state: &mut SessionState,
        command_tx: &messages::CommandTxToNetwork,
        storage_tx: &messages::CommandTxToStorage,
    ) -> Result<()> {
        let peer = state.peers.get_mut(&peer_id).ok_or_else(|| anyhow!("Received message from unknown peer {peer_id:?}"))?;

        match msg {
            PeerMessage::Bitfield(bitfield) => {
                peer.bitfield = bitfield.to_vec();
                for i in 0..state.pieces.len() {
                    if peer_has_piece(&peer.bitfield, i) {
                        state.piece_rarity[i] += 1;
                    }
                }
                command_tx.send(CommandToNetwork::SendMessage(peer_id, PeerMessage::Interested)).await?;
            }
            PeerMessage::Unchoke => {
                peer.choked = false;
                self.run_scheduler(state, command_tx).await?;
            }
            PeerMessage::Piece { index, begin, data } => {
                if let Some(piece) = state.in_flight_pieces.get_mut(&(index as usize)) {
                    let block_index = (begin / (16 * 1024)) as usize;
                    if !piece.blocks_received[block_index] {
                        piece.blocks_received[block_index] = true;
                        piece.data[begin as usize..begin as usize + data.len()].copy_from_slice(&data);

                        if piece.blocks_received.iter().all(|&b| b) {
                            let mut hasher = Sha1::new();
                            hasher.update(&piece.data);
                            let piece_hash: [u8; 20] = hasher.finalize().into();
                            let expected_hash = &state.metadata.info.pieces[index as usize * 20..(index as usize + 1) * 20];

                            if piece_hash == expected_hash {
                                info!("Piece {index} successfully downloaded and verified.");
                                state.pieces[index as usize] = PieceStatus::Have;
                                state._downloaded_pieces += 1;
                                storage_tx.send(CommandToStorage::WritePiece {
                                    index: index as usize,
                                    data: piece.data.clone(),
                                }).await?;
                                for &id in state.peers.keys() {
                                    command_tx.send(CommandToNetwork::SendMessage(id, PeerMessage::Have(index))).await?;
                                }
                            } else {
                                warn!("Piece {index} hash mismatch. Re-queuing.");
                                state.pieces[index as usize] = PieceStatus::Needed;
                            }
                            state.in_flight_pieces.remove(&(index as usize));
                            self.run_scheduler(state, command_tx).await?;
                        }
                    }
                }
            }
            _ => {}
        }
        Ok(())
    }

    async fn run_scheduler(&self, state: &mut SessionState, command_tx: &messages::CommandTxToNetwork) -> Result<()> {
        if let Some((piece_index, _)) = state.pieces
            .iter()
            .enumerate()
            .filter(|(_, &status)| status == PieceStatus::Needed)
            .min_by_key(|(i, _)| (state.piece_rarity[*i], *i))
        {
            if let Some((&peer_id, _)) = state.peers.iter().find(|(_, peer)| !peer.choked && peer_has_piece(&peer.bitfield, piece_index)) {
                info!("Scheduler: Assigning piece {piece_index} to peer {peer_id:?}");
                state.pieces[piece_index] = PieceStatus::InFlight;
                
                let piece_length = state.metadata.info.piece_length;
                let last_piece_index = state.pieces.len() - 1;
                let piece_size = if piece_index == last_piece_index {
                    let remainder = state.metadata.info.length % piece_length;
                    if remainder == 0 { piece_length } else { remainder }
                } else {
                    piece_length
                };
                
                const BLOCK_SIZE: u32 = 16 * 1024;
                let block_count = (piece_size as f64 / BLOCK_SIZE as f64).ceil() as usize;

                state.in_flight_pieces.insert(
                    piece_index,
                    InFlightPiece {
                        peer_id,
                        blocks_received: vec![false; block_count],
                        _block_count: block_count,
                        data: vec![0; piece_size],
                    },
                );

                for i in 0..block_count {
                    let offset = (i * BLOCK_SIZE as usize) as u32;
                    let block_size = std::cmp::min(BLOCK_SIZE, piece_size as u32 - offset);
                    command_tx.send(CommandToNetwork::SendMessage(
                        peer_id,
                        PeerMessage::Request {
                            index: piece_index as u32,
                            begin: offset,
                            length: block_size,
                        },
                    )).await?;
                }
            }
        }
        Ok(())
    }
    
    fn handle_decode_command(&self, value: &str) -> Result<()> {
        let bencode_value: BencodeValue = serde_bencode::from_bytes(value.as_bytes())?;
        let json_value = bencode_to_json_value(bencode_value)?;
        let json_output = serde_json::to_string(&json_value)?;
        println!("{json_output}");
        Ok(())
    }
    
    fn handle_info_command(&self, path: &PathBuf) -> Result<()> {
        let (metadata, info_hash) = parse_torrent_file(path)?;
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

    async fn handle_peers_command(&self, path: &PathBuf) -> Result<()> {
        let peers = self.discover_peers(path).await?;
        for addr in peers {
            println!("{addr}");
        }
        Ok(())
    }
    
    async fn handle_handshake_command(&self, path: &PathBuf, peer_addr: SocketAddr) -> Result<()> {
        let (_, info_hash) = parse_torrent_file(path)?;
        let peer_id = generate_peer_id();
        let mut stream = TcpStream::connect(peer_addr).await?;
        let handshake_msg = build_handshake_message(&info_hash, &peer_id);
        stream.write_all(&handshake_msg).await?;
        let mut response_buffer = [0u8; 68];
        stream.read_exact(&mut response_buffer).await?;
        if response_buffer[28..48] != info_hash {
            return Err(anyhow::anyhow!("Handshake info hash mismatch"));
        }
        let response_peer_id = &response_buffer[48..68];
        println!("Peer ID: {}", hex::encode(response_peer_id));
        Ok(())
    }

    async fn handle_download_piece_command(
        &self,
        output_path: &PathBuf,
        torrent_path: &PathBuf,
        piece_index: usize,
    ) -> Result<()> {
        let (metadata, info_hash) = parse_torrent_file(torrent_path)?;
        let peer_id = generate_peer_id();
        let peers = self.discover_peers(torrent_path).await?;
        for peer_addr in peers {
            info!("Trying peer: {peer_addr}");
            match download_from_peer(peer_addr, &info_hash, &peer_id, &metadata, piece_index).await {
                Ok(piece_data) => {
                    std::fs::write(output_path, &piece_data)?;
                    info!("Piece {piece_index} downloaded to {}", output_path.display());
                    return Ok(());
                }
                Err(e) => {
                    warn!("Failed to download from peer {peer_addr}: {e}. Trying next peer.");
                }
            }
        }
        Err(anyhow!("All peers failed."))
    }

    async fn discover_peers(&self, path: &PathBuf) -> Result<Vec<SocketAddr>> {
        let (metadata, info_hash) = parse_torrent_file(path)?;
        let peer_id = generate_peer_id();
        let tracker_url = build_tracker_url(
            &metadata.announce,
            &info_hash,
            &peer_id,
            metadata.info.length,
        )?;
        let response_bytes = reqwest::get(tracker_url).await?.bytes().await?;
        let tracker_info: TrackerResponse = serde_bencode::from_bytes(&response_bytes)?;
        decode_peers_compact(&tracker_info.peers)
    }
}

//== Top-Level Helper Functions ==//

/// Checks if a peer has a specific piece based on their bitfield.
fn peer_has_piece(bitfield: &[u8], piece_index: usize) -> bool {
    let byte_index = piece_index / 8;
    let bit_index_in_byte = 7 - (piece_index % 8);
    if let Some(byte) = bitfield.get(byte_index) {
        (byte >> bit_index_in_byte) & 1 != 0
    } else {
        false
    }
}

fn bencode_to_json_value(bencode_value: BencodeValue) -> Result<JsonValue> {
    match bencode_value {
        BencodeValue::Bytes(b) => {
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
                let key_str =
                    String::from_utf8(key_bytes).context("Bencoded dictionary key is not valid UTF-8")?;
                let val_json = bencode_to_json_value(val)?;
                json_map.insert(key_str, val_json);
            }
            Ok(JsonValue::Object(json_map))
        }
    }
}

pub async fn run_client(cli: Cli) -> Result<()> {
    let config = Config::from(cli);
    let mut orchestrator = Orchestrator::new(config);
    orchestrator.run().await?;
    Ok(())
}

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

fn generate_peer_id() -> [u8; 20] {
    let mut id = [0u8; 20];
    id[..8].copy_from_slice(b"-CR0001-");
    id[8..].copy_from_slice(&[b'0'; 12]);
    id
}

pub fn build_handshake_message(info_hash: &[u8; 20], peer_id: &[u8; 20]) -> Vec<u8> {
    let mut msg = Vec::with_capacity(68);
    msg.push(19);
    msg.extend_from_slice(b"BitTorrent protocol");
    msg.extend_from_slice(&[0; 8]);
    msg.extend_from_slice(info_hash);
    msg.extend_from_slice(peer_id);
    msg
}

fn build_tracker_url(
    base: &str,
    info_hash: &[u8; 20],
    peer_id: &[u8; 20],
    length: usize,
) -> Result<String> {
    let info_hash_encoded = info_hash.iter().map(|&b| format!("%{:02x}", b)).collect::<String>();
    let peer_id_encoded = peer_id.iter().map(|&b| format!("%{:02x}", b)).collect::<String>();
    let params = serde_urlencoded::to_string([
        ("port", "6881"),
        ("uploaded", "0"),
        ("downloaded", "0"),
        ("left", &length.to_string()),
        ("compact", "1"),
    ])?;
    Ok(format!(
        "{}?info_hash={}&peer_id={}&{}",
        base, info_hash_encoded, peer_id_encoded, params
    ))
}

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
    if &response_buffer[28..48] != info_hash {
        return Err(anyhow!("Handshake info hash mismatch"));
    }
    let mut framed = Framed::new(stream, BitTorrentCodec);
    let peer_bitfield = loop {
        match framed.next().await.ok_or_else(|| anyhow!("Peer disconnected before sending bitfield"))?? {
            PeerMessage::Bitfield(bytes) => break bytes,
            PeerMessage::KeepAlive => continue,
            other => return Err(anyhow!("Expected bitfield, got {other:?}")),
        }
    };
    if !peer_has_piece(&peer_bitfield, piece_index) {
        return Err(anyhow!("Peer does not have piece {piece_index}"));
    }
    framed.send(PeerMessage::Interested).await?;
    let unchoke_msg = framed.next().await.ok_or_else(|| anyhow!("Peer did not send unchoke"))??;
    if !matches!(unchoke_msg, PeerMessage::Unchoke) {
        return Err(anyhow!("Expected unchoke message from peer, got {unchoke_msg:?}"));
    }
    const BLOCK_SIZE: u32 = 16 * 1024;
    let piece_length = metadata.info.piece_length;
    let last_piece_index = metadata.info.pieces.chunks(20).len() - 1;
    let piece_size = if piece_index == last_piece_index {
        let remainder = metadata.info.length % piece_length;
        if remainder == 0 { piece_length } else { remainder }
    } else {
        piece_length
    } as u32;
    
    let mut piece_data = Vec::with_capacity(piece_size as usize);
    
    let num_blocks = (piece_size as f64 / BLOCK_SIZE as f64).ceil() as u32;
    for block_index in 0..num_blocks {
        let offset = block_index * BLOCK_SIZE;
        let block_size = std::cmp::min(BLOCK_SIZE, piece_size - offset);
        framed.send(PeerMessage::Request {
            index: piece_index as u32,
            begin: offset,
            length: block_size,
        }).await?;
    }
    
    while piece_data.len() < piece_size as usize {
        if let Some(Ok(PeerMessage::Piece { data, .. })) = framed.next().await {
            piece_data.extend_from_slice(&data);
        } else {
            return Err(anyhow!("Peer disconnected or sent invalid message while sending piece data"));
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

/// Parses a magnet link to extract the info hash and tracker announce URL.
fn parse_magnet_link(magnet_link: &str) -> Result<([u8; 20], String)> {
    let url = Url::parse(magnet_link)?;
    
    let info_hash_hex = url.query_pairs()
        .find(|(key, _)| key == "xt")
        .map(|(_, val)| val.strip_prefix("urn:btih:").unwrap_or(&val).to_string())
        .ok_or_else(|| anyhow!("Magnet link missing 'xt' (info hash) parameter"))?;
    
    let announce = url.query_pairs()
        .find(|(key, _)| key == "tr")
        .map(|(_, val)| val.to_string())
        .ok_or_else(|| anyhow!("Magnet link missing 'tr' (tracker) parameter"))?;

    let mut info_hash = [0u8; 20];
    hex::decode_to_slice(&info_hash_hex, &mut info_hash)
        .with_context(|| format!("Failed to decode info hash from hex: {info_hash_hex}"))?;
    
    Ok((info_hash, announce))
}

/// Builds a handshake message that signals support for the Extension Protocol (BEP 10).
fn build_extended_handshake_message(info_hash: &[u8; 20], peer_id: &[u8; 20]) -> Vec<u8> {
    let mut msg = Vec::with_capacity(68);
    msg.push(19);
    msg.extend_from_slice(b"BitTorrent protocol");
    let mut reserved = [0u8; 8];
    reserved[5] |= 0x10; // Set the 20th bit from the right (Extension Protocol)
    msg.extend_from_slice(&reserved);
    msg.extend_from_slice(info_hash);
    msg.extend_from_slice(peer_id);
    msg
}