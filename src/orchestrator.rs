use crate::{
    cli::{Cli, Command, Config},
    messages::{
        self, CommandToNetwork, CommandToStorage, EventFromNetwork, EventFromStorage, PeerId,
    },
    network::NetworkService,
    pwp::{BitTorrentCodec, PeerMessage},
    session::{InFlightPiece, PeerState, PieceStatus, SessionState},
    storage::StorageService,
    tasks::{
        handle_decode_command, handle_handshake_command, handle_info_command,
        handle_magnet_download_piece, handle_magnet_handshake, handle_magnet_info,
        handle_magnet_parse, handle_peers_command, try_fetch_metadata_from_peer,
    },
    torrent::{decode_peers_compact, TorrentMetadata, TrackerResponse},
    utils::{
        build_handshake_message, build_tracker_url, generate_peer_id, parse_magnet_link,
        parse_torrent_file, peer_has_piece,
    },
};
use anyhow::{anyhow, Context, Result};
use futures::{stream::StreamExt, SinkExt};
use sha1::{Digest, Sha1};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::{collections::HashMap, path::Path};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tokio_util::codec::Framed;
use tracing::{info, warn};

/// A context object to hold the live state and communication channels
/// for the main event loop.
struct MainLoopContext<'a> {
    // Senders can be owned, as they are cheap to clone.
    command_tx: messages::CommandTxToNetwork,
    storage_tx: messages::CommandTxToStorage,
    // Receivers and state are mutable, so we borrow them.
    event_rx: &'a mut messages::EventRxFromNetwork,
    storage_rx: &'a mut messages::EventRxFromStorage,
    state: &'a mut SessionState,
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
            Command::Decode { value } => handle_decode_command(value)?,
            Command::Info { path } => handle_info_command(path)?,
            Command::Peers { path } => handle_peers_command(path).await?,
            Command::Handshake { path, peer_addr } => {
                handle_handshake_command(path, *peer_addr).await?
            }
            Command::DownloadPiece {
                output,
                path,
                piece_index,
            } => {
                self.handle_download_piece_command(output, path, *piece_index)
                    .await?
            }
            Command::Download { output, path } => {
                self.handle_download_command(output, path).await?
            }
            Command::MagnetParse { magnet_link } => handle_magnet_parse(magnet_link)?,
            Command::MagnetHandshake { magnet_link } => {
                handle_magnet_handshake(magnet_link).await?
            }
            Command::MagnetInfo { magnet_link } => handle_magnet_info(magnet_link).await?,
            Command::MagnetDownloadPiece {
                output,
                magnet_link,
                piece_index,
            } => handle_magnet_download_piece(output, magnet_link, *piece_index).await?,
            Command::MagnetDownload {
                output,
                magnet_link,
            } => self.handle_magnet_download(output, magnet_link).await?,
        }
        info!("Orchestrator shutting down.");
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
        let peers = self.discover_peers(&metadata, &info_hash, &peer_id).await?;
        for peer_addr in peers {
            info!("Trying peer: {peer_addr}");
            match download_from_peer(peer_addr, &info_hash, &peer_id, &metadata, piece_index).await
            {
                Ok(piece_data) => {
                    std::fs::write(output_path, &piece_data)?;
                    info!(
                        "Piece {piece_index} downloaded to {}",
                        output_path.display()
                    );
                    return Ok(());
                }
                Err(e) => {
                    warn!("Failed to download from peer {peer_addr}: {e}. Trying next peer.");
                }
            }
        }
        Err(anyhow!("All peers failed."))
    }

    async fn discover_peers(
        &self,
        metadata: &TorrentMetadata,
        info_hash: &[u8; 20],
        peer_id: &[u8; 20],
    ) -> Result<Vec<SocketAddr>> {
        // let (metadata, info_hash) = parse_torrent_file(path)?;
        // let peer_id = generate_peer_id();
        let tracker_url =
            build_tracker_url(&metadata.announce, info_hash, peer_id, metadata.info.length)?;
        let response_bytes = reqwest::get(tracker_url).await?.bytes().await?;
        let tracker_info: TrackerResponse = serde_bencode::from_bytes(&response_bytes)?;
        decode_peers_compact(&tracker_info.peers)
    }

    async fn handle_download_command(
        &self,
        output_path: &PathBuf,
        torrent_path: &PathBuf,
    ) -> Result<()> {
        let (metadata, info_hash) = parse_torrent_file(torrent_path)?;
        let peer_id = generate_peer_id();
        let initial_peers = self.discover_peers(&metadata, &info_hash, &peer_id).await?;
        let num_pieces = metadata.info.pieces.len() / 20;

        let mut state = SessionState {
            pieces: vec![PieceStatus::Needed; num_pieces],
            peers: HashMap::new(),
            piece_rarity: vec![0; num_pieces],
            in_flight_pieces: HashMap::new(),
            metadata,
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

        let mut context = MainLoopContext {
            command_tx: net_cmd_tx,
            storage_tx: storage_cmd_tx,
            event_rx: &mut net_event_rx,
            storage_rx: &mut storage_event_rx,
            state: &mut state,
        };

        self.run_main_loop(torrent_path, output_path, initial_peers, &mut context)
            .await?;

        Ok(())
    }

    async fn run_main_loop(
        &self,
        path: &Path,
        output_path: &Path,
        initial_peers: Vec<SocketAddr>,
        context: &mut MainLoopContext<'_>,
    ) -> Result<()> {
        info!("Starting main event loop for download.");

        for peer in initial_peers {
            context
                .command_tx
                .send(CommandToNetwork::ConnectToPeer(peer))
                .await?;
        }

        loop {
            if context.state.written_pieces as usize == context.state.pieces.len() {
                info!("Download complete!");
                println!("Downloaded {} to {}", path.display(), output_path.display());
                break;
            }

            tokio::select! {
                Some(event) = context.event_rx.recv() => {
                    self.handle_network_event(event, context).await?;
                }
                Some(event) = context.storage_rx.recv() => {
                    self.handle_storage_event(event, context.state).await?;
                }
                else => { info!("All event channels closed."); break; }
            }
        }
        Ok(())
    }

    async fn handle_network_event(
        &self,
        event: EventFromNetwork,
        context: &mut MainLoopContext<'_>,
    ) -> Result<()> {
        match event {
            EventFromNetwork::PeerConnected(id, addr) => {
                info!("Peer {id:?} connected at {addr}");
                let peer_state = PeerState {
                    choked: true,
                    bitfield: Vec::new(),
                };
                context.state.peers.insert(id, peer_state);
            }
            EventFromNetwork::MessageReceived(id, msg) => {
                self.handle_peer_message(
                    id,
                    msg,
                    context.state,
                    &context.command_tx,
                    &context.storage_tx,
                )
                .await?;
            }
            EventFromNetwork::PeerDisconnected(id) => {
                info!("Peer {id:?} disconnected.");
                if let Some(peer_state) = context.state.peers.remove(&id) {
                    // This check is important. If the peer disconnected before sending a bitfield,
                    // it hasn't contributed to the rarity map, so there's nothing to undo.
                    if !peer_state.bitfield.is_empty() {
                        for i in 0..context.state.pieces.len() {
                            if peer_has_piece(&peer_state.bitfield, i) {
                                // This peer is gone, so this piece is now one step rarer.
                                context.state.piece_rarity[i] -= 1;
                            }
                        }
                    }
                    for (piece_index, piece) in context.state.in_flight_pieces.iter() {
                        if piece.peer_id == id {
                            context.state.pieces[*piece_index] = PieceStatus::Needed;
                        }
                    }
                    context
                        .state
                        .in_flight_pieces
                        .retain(|_, p| p.peer_id != id);
                    self.run_scheduler(context.state, &context.command_tx)
                        .await?;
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
        msg: crate::pwp::PeerMessage,
        state: &mut SessionState,
        command_tx: &messages::CommandTxToNetwork,
        storage_tx: &messages::CommandTxToStorage,
    ) -> Result<()> {
        let peer = state
            .peers
            .get_mut(&peer_id)
            .ok_or_else(|| anyhow!("Received message from unknown peer {peer_id:?}"))?;

        match msg {
            crate::pwp::PeerMessage::Bitfield(bitfield) => {
                peer.bitfield = bitfield.to_vec();
                for i in 0..state.pieces.len() {
                    if peer_has_piece(&peer.bitfield, i) {
                        state.piece_rarity[i] += 1;
                    }
                }
                command_tx
                    .send(CommandToNetwork::SendMessage(
                        peer_id,
                        crate::pwp::PeerMessage::Interested,
                    ))
                    .await?;
            }
            crate::pwp::PeerMessage::Unchoke => {
                peer.choked = false;
                self.run_scheduler(state, command_tx).await?;
            }
            crate::pwp::PeerMessage::Piece { index, begin, data } => {
                if let Some(piece) = state.in_flight_pieces.get_mut(&(index as usize)) {
                    let block_index = (begin / (16 * 1024)) as usize;
                    if !piece.blocks_received[block_index] {
                        piece.blocks_received[block_index] = true;
                        piece.data[begin as usize..begin as usize + data.len()]
                            .copy_from_slice(&data);

                        if piece.blocks_received.iter().all(|&b| b) {
                            let mut hasher = Sha1::new();
                            hasher.update(&piece.data);
                            let piece_hash: [u8; 20] = hasher.finalize().into();
                            let expected_hash = &state.metadata.info.pieces
                                [index as usize * 20..(index as usize + 1) * 20];

                            if piece_hash == expected_hash {
                                info!("Piece {index} successfully downloaded and verified.");
                                state.pieces[index as usize] = PieceStatus::Have;
                                // state._downloaded_pieces += 1;
                                storage_tx
                                    .send(CommandToStorage::WritePiece {
                                        index: index as usize,
                                        data: piece.data.clone(),
                                    })
                                    .await?;
                                for &id in state.peers.keys() {
                                    command_tx
                                        .send(CommandToNetwork::SendMessage(
                                            id,
                                            crate::pwp::PeerMessage::Have(index),
                                        ))
                                        .await?;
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

    async fn run_scheduler(
        &self,
        state: &mut SessionState,
        command_tx: &messages::CommandTxToNetwork,
    ) -> Result<()> {
        if let Some((piece_index, _)) = state
            .pieces
            .iter()
            .enumerate()
            .filter(|(_, &status)| status == PieceStatus::Needed)
            // Use `min_by_key` to find the piece with the lowest rarity count.
            // The piece index is used as a secondary key to break ties deterministically.
            .min_by_key(|(i, _)| (state.piece_rarity[*i], *i))
        {
            if let Some((&peer_id, _)) = state
                .peers
                .iter()
                .find(|(_, peer)| !peer.choked && peer_has_piece(&peer.bitfield, piece_index))
            {
                info!("Scheduler: Assigning piece {piece_index} to peer {peer_id:?}");
                state.pieces[piece_index] = PieceStatus::InFlight;

                let piece_length = state.metadata.info.piece_length;
                let last_piece_index = state.pieces.len() - 1;
                let piece_size = if piece_index == last_piece_index {
                    let remainder = state.metadata.info.length % piece_length;
                    if remainder == 0 {
                        piece_length
                    } else {
                        remainder
                    }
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
                        // _block_count: block_count,
                        data: vec![0; piece_size],
                    },
                );

                for i in 0..block_count {
                    let offset = (i * BLOCK_SIZE as usize) as u32;
                    let block_size = std::cmp::min(BLOCK_SIZE, piece_size as u32 - offset);
                    command_tx
                        .send(CommandToNetwork::SendMessage(
                            peer_id,
                            crate::pwp::PeerMessage::Request {
                                index: piece_index as u32,
                                begin: offset,
                                length: block_size,
                            },
                        ))
                        .await?;
                }
            }
        }
        Ok(())
    }

    /// Handles the `magnet_download` command.
    pub async fn handle_magnet_download(
        &self,
        output_path: &PathBuf,
        magnet_link: &str,
    ) -> Result<()> {
        info!("Starting download from magnet link...");

        // --- Phase 1: Acquire Metadata (reusing our robust task helper) ---
        let (info_hash, announce) = parse_magnet_link(magnet_link)?;
        let peer_id = generate_peer_id();
        // let tracker_url = build_tracker_url(&announce, &info_hash, &peer_id, 1)?;
        // let response_bytes = reqwest::get(tracker_url).await?.bytes().await?;
        // let tracker_info: TrackerResponse = serde_bencode::from_bytes(&response_bytes)?;

        let temp_metadata_for_tracker = TorrentMetadata {
            announce: announce.clone(),
            info: crate::torrent::TorrentInfo {
                name: "".to_string(), // Name is unknown
                length: 1,            // Use a non-zero length
                piece_length: 0,
                pieces: Vec::new(),
            },
        };
        let peers = self
            .discover_peers(&temp_metadata_for_tracker, &info_hash, &peer_id)
            .await?;

        let mut info_bytes = None;
        for peer_addr in &peers {
            info!("Attempting to fetch metadata from peer: {peer_addr}");
            match try_fetch_metadata_from_peer(*peer_addr, &info_hash, &peer_id).await {
                Ok(bytes) => {
                    info_bytes = Some(bytes);
                    break; // Success!
                }
                Err(e) => warn!(error = ?e, "Failed to fetch metadata from peer, trying next"),
            }
        }
        let info_bytes =
            info_bytes.ok_or_else(|| anyhow!("Could not fetch metadata from any peer."))?;
        let info: crate::torrent::TorrentInfo = serde_bencode::from_bytes(&info_bytes)?;

        // --- Phase 2: Start Concurrent Download (reusing the `download` command's logic) ---
        info!("Metadata acquired. Starting concurrent download.");

        // We now have all the necessary info to construct the full metadata object.
        let metadata = TorrentMetadata { announce, info };
        let num_pieces = metadata.info.pieces.len() / 20;

        let mut state = SessionState {
            pieces: vec![PieceStatus::Needed; num_pieces],
            peers: HashMap::new(),
            piece_rarity: vec![0; num_pieces],
            in_flight_pieces: HashMap::new(),
            metadata,
            written_pieces: 0,
        };

        // Create all the channels for the services.
        let (net_cmd_tx, net_cmd_rx) = mpsc::channel(32);
        let (net_event_tx, mut net_event_rx) = mpsc::channel(32);
        let (storage_cmd_tx, storage_cmd_rx) = mpsc::channel(32);
        let (storage_event_tx, mut storage_event_rx) = mpsc::channel(32);

        // Spawn the Network Service.
        let mut network_service = NetworkService::new(net_cmd_rx, net_event_tx, info_hash, peer_id);
        tokio::spawn(async move { network_service.run().await });

        if let Some(parent) = output_path.parent() {
            std::fs::create_dir_all(parent).with_context(|| {
                format!("Failed to create parent directory: {}", parent.display())
            })?;
        }

        // Spawn the Storage Service.
        let mut storage_service = StorageService::new(
            storage_cmd_rx,
            storage_event_tx,
            output_path,
            &state.metadata,
        )
        .await?;
        tokio::spawn(async move { storage_service.run().await });

        // A magnet link doesn't have a filename, so we use a placeholder for logging.
        let temp_torrent_path = PathBuf::from("magnet.torrent");

        let mut context = MainLoopContext {
            command_tx: net_cmd_tx,
            storage_tx: storage_cmd_tx,
            event_rx: &mut net_event_rx,
            storage_rx: &mut storage_event_rx,
            state: &mut state,
        };

        // Enter the main event loop to download the file.
        self.run_main_loop(&temp_torrent_path, output_path, peers, &mut context)
            .await
    }
}

pub async fn run_client(cli: Cli) -> Result<()> {
    let config = Config::from(cli);
    let mut orchestrator = Orchestrator::new(config);
    orchestrator.run().await?;
    Ok(())
}

// A simple helper for the download_piece command, which is a self-contained task.
pub async fn download_from_peer(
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
        match framed
            .next()
            .await
            .ok_or_else(|| anyhow!("Peer disconnected before sending bitfield"))??
        {
            PeerMessage::Bitfield(bytes) => break bytes,
            PeerMessage::KeepAlive => continue,
            other => return Err(anyhow!("Expected bitfield, got {other:?}")),
        }
    };
    if !peer_has_piece(&peer_bitfield, piece_index) {
        return Err(anyhow!("Peer does not have piece {piece_index}"));
    }
    framed.send(PeerMessage::Interested).await?;
    let unchoke_msg = framed
        .next()
        .await
        .ok_or_else(|| anyhow!("Peer did not send unchoke"))??;
    if !matches!(unchoke_msg, PeerMessage::Unchoke) {
        return Err(anyhow!(
            "Expected unchoke message from peer, got {unchoke_msg:?}"
        ));
    }
    const BLOCK_SIZE: u32 = 16 * 1024;
    let piece_length = metadata.info.piece_length;
    let last_piece_index = metadata.info.pieces.chunks(20).len() - 1;
    let piece_size = if piece_index == last_piece_index {
        let remainder = metadata.info.length % piece_length;
        if remainder == 0 {
            piece_length
        } else {
            remainder
        }
    } else {
        piece_length
    } as u32;

    let mut piece_data = Vec::with_capacity(piece_size as usize);

    let num_blocks = (piece_size as f64 / BLOCK_SIZE as f64).ceil() as u32;
    for block_index in 0..num_blocks {
        let offset = block_index * BLOCK_SIZE;
        let block_size = std::cmp::min(BLOCK_SIZE, piece_size - offset);
        framed
            .send(PeerMessage::Request {
                index: piece_index as u32,
                begin: offset,
                length: block_size,
            })
            .await?;
    }

    while piece_data.len() < piece_size as usize {
        if let Some(Ok(PeerMessage::Piece { data, .. })) = framed.next().await {
            piece_data.extend_from_slice(&data);
        } else {
            return Err(anyhow!(
                "Peer disconnected or sent invalid message while sending piece data"
            ));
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
