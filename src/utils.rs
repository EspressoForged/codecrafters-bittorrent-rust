use crate::pwp::PeerMessage;
use crate::torrent::TorrentMetadata;
use anyhow::{anyhow, Context, Result};
use bytes::BytesMut;
use bytes::BufMut;
use serde_bencode::value::Value as BencodeValue;
use serde_json::Value as JsonValue;
use sha1::{Digest, Sha1};
use std::path::PathBuf;
use url::Url;

/// A helper module for encoding and decoding hexadecimal strings.
pub mod hex {
    pub fn encode(bytes: impl AsRef<[u8]>) -> String {
        ::hex::encode(bytes)
    }
    pub fn decode_to_slice(hex_str: &str, slice: &mut [u8]) -> Result<(), ::hex::FromHexError> {
        ::hex::decode_to_slice(hex_str, slice)
    }
}

/// Checks if a peer has a specific piece based on their bitfield.
pub fn peer_has_piece(bitfield: &[u8], piece_index: usize) -> bool {
    let byte_index = piece_index / 8;
    let bit_index_in_byte = 7 - (piece_index % 8);
    if let Some(byte) = bitfield.get(byte_index) {
        (byte >> bit_index_in_byte) & 1 != 0
    } else {
        false
    }
}

/// Converts a `serde_bencode::Value` into a `serde_json::Value`.
pub fn bencode_to_json_value(bencode_value: BencodeValue) -> Result<JsonValue> {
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

/// Parses a .torrent file and calculates its info hash.
pub fn parse_torrent_file(path: &PathBuf) -> Result<(TorrentMetadata, [u8; 20])> {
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

/// Generates this client's 20-byte peer ID.
pub fn generate_peer_id() -> [u8; 20] {
    let mut id = [0u8; 20];
    id[..8].copy_from_slice(b"-CR0001-");
    id[8..].copy_from_slice(&[b'0'; 12]);
    id
}

/// Builds the standard 68-byte handshake message.
pub fn build_handshake_message(info_hash: &[u8; 20], peer_id: &[u8; 20]) -> Vec<u8> {
    let mut msg = Vec::with_capacity(68);
    msg.push(19);
    msg.extend_from_slice(b"BitTorrent protocol");
    msg.extend_from_slice(&[0; 8]);
    msg.extend_from_slice(info_hash);
    msg.extend_from_slice(peer_id);
    msg
}

/// Builds a handshake message that signals support for the Extension Protocol (BEP 10).
pub fn build_extended_handshake_message(info_hash: &[u8; 20], peer_id: &[u8; 20]) -> Vec<u8> {
    let mut msg = Vec::with_capacity(68);
    msg.push(19);
    msg.extend_from_slice(b"BitTorrent protocol");
    let mut reserved = [0u8; 8];
    reserved[5] |= 0x10;
    msg.extend_from_slice(&reserved);
    msg.extend_from_slice(info_hash);
    msg.extend_from_slice(peer_id);
    msg
}

/// Builds the full tracker URL with URL-encoded parameters.
pub fn build_tracker_url(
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

/// Parses a magnet link to extract the info hash and tracker announce URL.
pub fn parse_magnet_link(magnet_link: &str) -> Result<([u8; 20], String)> {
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