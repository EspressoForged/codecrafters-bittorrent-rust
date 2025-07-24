//! Contains the logic for single-shot commands like `info`, `peers`, etc.

use crate::{
    pwp::{BitTorrentCodec, PeerMessage},
    torrent::{decode_peers_compact, TorrentMetadata, TrackerResponse},
    utils::{
        bencode_to_json_value,
        build_extended_handshake_message,
        build_handshake_message,
        build_tracker_url,
        generate_peer_id,
        hex,
        parse_magnet_link,
        parse_torrent_file,
        // peer_has_piece,
    },
};
use anyhow::{anyhow, Context, Result};
use bytes::{Buf, BufMut, BytesMut};
use futures::{stream::StreamExt, SinkExt};
use serde::{Deserialize, Serialize};
use serde_bencode::value::Value as BencodeValue;
use sha1::{Digest, Sha1};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    time::timeout,
};
use tokio_util::codec::Framed;
use tracing::{info, warn};

//== Structs for Magnet Link Tasks ==//

#[derive(Debug, Serialize, Deserialize)]
pub struct ExtendedHandshakePayload {
    #[serde(rename = "m")]
    pub message_ids: HashMap<String, i64>,
    #[serde(rename = "metadata_size")]
    pub metadata_size: Option<i64>,
}

#[derive(Debug, Serialize)]
pub struct MetadataRequest {
    pub msg_type: u8,
    pub piece: usize,
}

#[derive(Debug, Deserialize)]
pub struct MetadataResponse {
    pub msg_type: u8,
    pub piece: usize,
    #[serde(default)]
    pub total_size: Option<usize>,
}

//== Handler Functions ==//

pub fn handle_decode_command(value: &str) -> Result<()> {
    let bencode_value: BencodeValue = serde_bencode::from_bytes(value.as_bytes())?;
    let json_value = bencode_to_json_value(bencode_value)?;
    let json_output = serde_json::to_string(&json_value)?;
    println!("{json_output}");
    Ok(())
}

pub fn handle_info_command(path: &PathBuf) -> Result<()> {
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

pub async fn handle_peers_command(path: &PathBuf) -> Result<()> {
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
    let peer_addrs = decode_peers_compact(&tracker_info.peers)?;
    for addr in peer_addrs {
        println!("{addr}");
    }
    Ok(())
}

pub async fn handle_handshake_command(path: &PathBuf, peer_addr: SocketAddr) -> Result<()> {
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

pub fn handle_magnet_parse(magnet_link: &str) -> Result<()> {
    let (info_hash, announce) = parse_magnet_link(magnet_link)?;
    println!("Info Hash: {}", hex::encode(info_hash));
    println!("Tracker URL: {announce}");
    Ok(())
}

pub async fn handle_magnet_handshake(magnet_link: &str) -> Result<()> {
    let (info_hash, announce) = parse_magnet_link(magnet_link)?;
    let peer_id = generate_peer_id();
    let tracker_url = build_tracker_url(&announce, &info_hash, &peer_id, 1)?;
    let response_bytes = reqwest::get(tracker_url).await?.bytes().await?;
    let tracker_info: TrackerResponse = serde_bencode::from_bytes(&response_bytes)?;
    let peers = decode_peers_compact(&tracker_info.peers)?;
    let peer_addr = peers.first().ok_or_else(|| anyhow!("No peers found"))?;
    let mut stream = TcpStream::connect(peer_addr).await?;
    let handshake_msg = build_extended_handshake_message(&info_hash, &peer_id);
    stream.write_all(&handshake_msg).await?;
    let mut response_buffer = [0u8; 68];
    stream.read_exact(&mut response_buffer).await?;
    if response_buffer[28..48] != info_hash {
        return Err(anyhow::anyhow!("Handshake info hash mismatch"));
    }
    if (response_buffer[25] & 0x10) == 0 {
        return Err(anyhow::anyhow!("Peer does not support extension protocol"));
    }
    let response_peer_id = &response_buffer[48..68];
    println!("Peer ID: {}", hex::encode(response_peer_id));
    let mut framed = Framed::new(stream, BitTorrentCodec);
    let our_ext_handshake = ExtendedHandshakePayload {
        message_ids: HashMap::from([("ut_metadata".to_string(), 1)]),
        metadata_size: None,
    };
    let payload = serde_bencode::to_bytes(&our_ext_handshake)?;
    let mut full_payload = BytesMut::with_capacity(1 + payload.len());
    full_payload.put_u8(0);
    full_payload.put(&payload[..]);
    framed
        .send(PeerMessage::Extended(full_payload.freeze()))
        .await?;
    loop {
        let Some(Ok(msg)) = framed.next().await else {
            return Err(anyhow!(
                "Peer disconnected before sending extended handshake"
            ));
        };
        if let PeerMessage::Extended(mut payload) = msg {
            if payload.get_u8() == 0 {
                let decoded: ExtendedHandshakePayload = serde_bencode::from_bytes(&payload)?;
                if let Some(metadata_id) = decoded.message_ids.get("ut_metadata") {
                    println!("Peer Metadata Extension ID: {metadata_id}");
                    break;
                }
            }
        }
    }
    Ok(())
}

pub async fn handle_magnet_info(magnet_link: &str) -> Result<()> {
    let (info_hash, announce) = parse_magnet_link(magnet_link)?;
    let peer_id = generate_peer_id();
    let tracker_url = build_tracker_url(&announce, &info_hash, &peer_id, 1)?;
    let response_bytes = reqwest::get(tracker_url).await?.bytes().await?;
    let tracker_info: TrackerResponse = serde_bencode::from_bytes(&response_bytes)?;
    let peers = decode_peers_compact(&tracker_info.peers)?;

    let mut info_bytes = None;
    for peer_addr in peers {
        info!("Attempting to fetch metadata from peer: {peer_addr}");
        match try_fetch_metadata_from_peer(peer_addr, &info_hash, &peer_id).await {
            Ok(bytes) => {
                info_bytes = Some(bytes);
                break;
            }
            Err(e) => {
                warn!(error = ?e, "Failed to fetch metadata from peer, trying next");
            }
        }
    }

    let info_bytes =
        info_bytes.ok_or_else(|| anyhow!("Could not fetch metadata from any peer."))?;

    let mut hasher = Sha1::new();
    hasher.update(&info_bytes);
    let received_hash: [u8; 20] = hasher.finalize().into();
    if received_hash != info_hash {
        return Err(anyhow!("Metadata hash mismatch"));
    }
    let info: crate::torrent::TorrentInfo = serde_bencode::from_bytes(&info_bytes)?;
    println!("Tracker URL: {announce}");
    println!("Length: {}", info.length);
    println!("Info Hash: {}", hex::encode(info_hash));
    println!("Piece Length: {}", info.piece_length);
    println!("Piece Hashes:");
    for chunk in info.pieces.chunks(20) {
        println!("{}", hex::encode(chunk));
    }

    Ok(())
}

/// The handler for the `magnet_download_piece` command.
pub async fn handle_magnet_download_piece(
    output_path: &PathBuf,
    magnet_link: &str,
    piece_index: usize,
) -> Result<()> {
    // --- Phase 1: Acquire Metadata ---
    let (info_hash, announce) = parse_magnet_link(magnet_link)?;
    let peer_id = generate_peer_id();
    let tracker_url = build_tracker_url(&announce, &info_hash, &peer_id, 1)?;
    let response_bytes = reqwest::get(tracker_url).await?.bytes().await?;
    let tracker_info: TrackerResponse = serde_bencode::from_bytes(&response_bytes)?;
    let peers = decode_peers_compact(&tracker_info.peers)?;

    let mut info_bytes = None;
    for peer_addr in &peers {
        match try_fetch_metadata_from_peer(*peer_addr, &info_hash, &peer_id).await {
            Ok(bytes) => {
                info_bytes = Some(bytes);
                break;
            }
            Err(e) => warn!(error = ?e, "Failed to fetch metadata, trying next"),
        }
    }
    let info_bytes = info_bytes.ok_or_else(|| anyhow!("Could not fetch metadata"))?;
    let info: crate::torrent::TorrentInfo = serde_bencode::from_bytes(&info_bytes)?;

    // Construct a temporary `TorrentMetadata` object to pass to the download helper
    let metadata = TorrentMetadata { announce, info };

    // --- Phase 2: Download the Piece ---
    for peer_addr in peers {
        info!("Trying peer {peer_addr} for piece download");
        // Reuse the robust, working helper from the orchestrator
        match crate::orchestrator::download_from_peer(
            peer_addr,
            &info_hash,
            &peer_id,
            &metadata,
            piece_index,
        )
        .await
        {
            Ok(piece_data) => {
                std::fs::write(output_path, &piece_data)?;
                info!(
                    "Piece {piece_index} downloaded to {}",
                    output_path.display()
                );
                println!(
                    "Piece {} downloaded to {}.",
                    piece_index,
                    output_path.display()
                );
                return Ok(()); // Success!
            }
            Err(e) => {
                warn!(error = ?e, "Failed to download piece from peer, trying next");
            }
        }
    }

    Err(anyhow!("All peers failed to provide piece {piece_index}."))
}

/// The definitive, robust implementation for the entire post-handshake
/// metadata exchange process with a single peer.
pub(crate) async fn try_fetch_metadata_from_peer(
    peer_addr: SocketAddr,
    info_hash: &[u8; 20],
    peer_id: &[u8; 20],
) -> Result<Vec<u8>> {
    const TIMEOUT: Duration = Duration::from_secs(5);

    // --- Phase 1: Connection & Standard Handshake ---
    let stream = timeout(TIMEOUT, TcpStream::connect(peer_addr))
        .await
        .context("Connection timed out")??;

    // The handshake is raw bytes, not a length-prefixed `PeerMessage`.
    // We handle it by writing directly to the stream before using the codec.
    let mut framed = Framed::new(stream, BitTorrentCodec);
    let handshake_msg = build_extended_handshake_message(info_hash, peer_id);
    framed.get_mut().write_all(&handshake_msg).await?;

    let mut response_buffer = [0u8; 68];
    timeout(TIMEOUT, framed.get_mut().read_exact(&mut response_buffer)).await??;

    if response_buffer[28..48] != *info_hash || (response_buffer[25] & 0x10) == 0 {
        return Err(anyhow!(
            "Invalid handshake response or no extension support"
        ));
    }

    // --- Phase 2: Extended Handshake Exchange ---
    const OUR_UT_METADATA_ID: i64 = 1; // The ID we will use for ut_metadata messages
    let our_ext_handshake = ExtendedHandshakePayload {
        message_ids: HashMap::from([("ut_metadata".to_string(), OUR_UT_METADATA_ID)]),
        metadata_size: None, // We don't know the size yet, peer will tell us
    };
    let payload = serde_bencode::to_bytes(&our_ext_handshake)?;
    let mut full_payload = BytesMut::with_capacity(1 + payload.len());
    full_payload.put_u8(0); // extended message ID for handshake is 0
    full_payload.put(&payload[..]);
    framed
        .send(PeerMessage::Extended(full_payload.freeze()))
        .await?;

    // This loop waits for the peer's extended handshake, ignoring other messages.
    let (peer_ut_metadata_id, metadata_size) = loop {
        let msg = timeout(TIMEOUT, framed.next())
            .await
            .context("Timeout waiting for extended handshake")?
            .ok_or_else(|| anyhow!("Peer disconnected"))?
            .context("Error reading message from peer")?;

        match msg {
            PeerMessage::Extended(mut payload) => {
                if payload.get_u8() == 0 {
                    // Is it an extended handshake?
                    let decoded: ExtendedHandshakePayload = serde_bencode::from_bytes(&payload)?;
                    let id = decoded.message_ids.get("ut_metadata").copied();
                    let size = decoded.metadata_size;
                    if let (Some(id), Some(size)) = (id, size) {
                        break (id, size); // Success, exit this loop
                    }
                }
            }
            // Gracefully ignore other valid messages during this phase
            _ => info!("Ignoring non-extended-handshake message: {msg:?}"),
        }
    };

    // --- Phase 3: Metadata Piece Download ---
    // Per the spec, we only need to download piece 0.
    let request = MetadataRequest {
        msg_type: 0,
        piece: 0,
    };
    let req_payload = serde_bencode::to_bytes(&request)?;
    let mut full_req_payload = BytesMut::with_capacity(1 + req_payload.len());
    full_req_payload.put_u8(peer_ut_metadata_id as u8);
    full_req_payload.put(&req_payload[..]);
    framed
        .send(PeerMessage::Extended(full_req_payload.freeze()))
        .await?;

    // This final loop waits for the single metadata piece response.
    let info_bytes = loop {
        let msg = timeout(TIMEOUT, framed.next())
            .await
            .context("Timeout waiting for metadata piece")?
            .ok_or_else(|| anyhow!("Peer disconnected"))?
            .context("Error reading message from peer")?;

        if let PeerMessage::Extended(mut payload) = msg {
            let extended_msg_id = payload.get_u8();
            if extended_msg_id as i64 == OUR_UT_METADATA_ID {
                // 1. Parse the start of the payload as a generic Bencode value.
                let header_value: BencodeValue = serde_bencode::from_bytes(&payload)?;

                // 2. Re-serialize the parsed value back to bytes to find out its exact length.
                let dict_bytes = serde_bencode::to_bytes(&header_value)?;
                let dict_len = dict_bytes.len();

                // 3. The data is the rest of the payload *after* the header's length.
                // `split_off` is on BytesMut, so we convert first.
                let mut mutable_payload = BytesMut::from(payload.as_ref());
                mutable_payload.advance(dict_len);
                let data_bytes = mutable_payload.to_vec();

                // 4. Now, parse the known-good header bytes into our specific struct.
                let response: MetadataResponse = serde_bencode::from_bytes(&dict_bytes)?;

                if response.msg_type == 1 && response.piece == 0 {
                    if data_bytes.len() == metadata_size as usize {
                        break data_bytes; // Success!
                    } else {
                        return Err(anyhow!("Metadata piece size mismatch"));
                    }
                }
            }
        }
    };

    Ok(info_bytes)
}
