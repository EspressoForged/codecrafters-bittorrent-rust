//! This module handles the peer-wire protocol (PWP) messages.

use crate::utils::hex;
use anyhow::{anyhow, Result};
use bytes::{Buf, BufMut, Bytes, BytesMut};
use tokio_util::codec::{Decoder, Encoder};

/// A message exchanged between two BitTorrent peers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PeerMessage {
    KeepAlive,
    Choke,
    Unchoke,
    Interested,
    NotInterested,
    Have(u32), // piece_index
    Bitfield(Bytes),
    Request {
        index: u32,  // piece_index
        begin: u32,  // offset within the piece
        length: u32, // block length
    },
    Piece {
        index: u32, // piece_index
        begin: u32, // offset within the piece
        data: Bytes,
    },
    Cancel {
        index: u32,
        begin: u32,
        length: u32,
    },
    Extended(Bytes),
}

/// A simple, empty struct used to represent our codec.
/// It holds no state.
pub struct BitTorrentCodec;

//== DECODER IMPLEMENTATION ==//
//  (Bytes -> PeerMessage)
//
//  Message Format:
//  - Length Prefix: 4 bytes, big-endian u32
//  - Message ID:    1 byte (optional)
//  - Payload:       N bytes (optional)

impl Decoder for BitTorrentCodec {
    type Item = PeerMessage;
    type Error = anyhow::Error;

    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Self::Item>> {
        // A keep-alive message is 4 bytes of all zeros.
        if src.len() >= 4 && src[..4] == [0, 0, 0, 0] {
            src.advance(4);
            return Ok(Some(PeerMessage::KeepAlive));
        }

        // We need at least 4 bytes for the length prefix.
        if src.len() < 4 {
            return Ok(None);
        }

        // Read the length prefix without consuming it from the buffer yet.
        let length_prefix = u32::from_be_bytes(src[0..4].try_into().unwrap());
        let frame_len = length_prefix as usize;

        // Check if we have the full message frame in the buffer.
        if src.len() < 4 + frame_len {
            // Not enough data yet.
            return Ok(None);
        }

        // We have a full frame, so we can consume it.
        src.advance(4); // Consume the length prefix

        // If the length was 0, it's a KeepAlive.
        if length_prefix == 0 {
            return Ok(Some(PeerMessage::KeepAlive));
        }

        let payload = src.split_to(frame_len).freeze(); // Get the payload

        // The first byte of the payload is the message ID.
        let message_id = payload[0];
        let mut payload_body = payload;
        payload_body.advance(1); // Move past the message ID

        let message = match message_id {
            0 => PeerMessage::Choke,
            1 => PeerMessage::Unchoke,
            2 => PeerMessage::Interested,
            3 => PeerMessage::NotInterested,
            4 => PeerMessage::Have(payload_body.get_u32()),
            5 => PeerMessage::Bitfield(payload_body),
            6 => PeerMessage::Request {
                index: payload_body.get_u32(),
                begin: payload_body.get_u32(),
                length: payload_body.get_u32(),
            },
            7 => PeerMessage::Piece {
                index: payload_body.get_u32(),
                begin: payload_body.get_u32(),
                data: payload_body,
            },
            8 => PeerMessage::Cancel {
                index: payload_body.get_u32(),
                begin: payload_body.get_u32(),
                length: payload_body.get_u32(),
            },
            20 => PeerMessage::Extended(payload_body),
            _ => {
                return Err(anyhow!(
                    "Received unknown message ID: {}",
                    hex::encode([message_id])
                ));
            }
        };

        Ok(Some(message))
    }
}

//== ENCODER IMPLEMENTATION ==//
//  (PeerMessage -> Bytes)

impl Encoder<PeerMessage> for BitTorrentCodec {
    type Error = anyhow::Error;

    fn encode(&mut self, item: PeerMessage, dst: &mut BytesMut) -> Result<()> {
        match item {
            PeerMessage::KeepAlive => {
                dst.put_u32(0);
            }
            PeerMessage::Choke => {
                dst.put_u32(1); // length prefix
                dst.put_u8(0); // message id
            }
            PeerMessage::Unchoke => {
                dst.put_u32(1);
                dst.put_u8(1);
            }
            PeerMessage::Interested => {
                dst.put_u32(1);
                dst.put_u8(2);
            }
            PeerMessage::NotInterested => {
                dst.put_u32(1);
                dst.put_u8(3);
            }
            PeerMessage::Have(piece_index) => {
                dst.put_u32(5); // 1 byte for id + 4 for index
                dst.put_u8(4);
                dst.put_u32(piece_index);
            }
            PeerMessage::Bitfield(bitfield) => {
                dst.put_u32(1 + bitfield.len() as u32);
                dst.put_u8(5);
                dst.put(&bitfield[..]);
            }
            PeerMessage::Request {
                index,
                begin,
                length,
            } => {
                dst.put_u32(13); // 1 for id + 3 * 4 for payload
                dst.put_u8(6);
                dst.put_u32(index);
                dst.put_u32(begin);
                dst.put_u32(length);
            }
            PeerMessage::Piece { index, begin, data } => {
                dst.put_u32(9 + data.len() as u32); // 1 for id + 2 * 4 for index/begin + data
                dst.put_u8(7);
                dst.put_u32(index);
                dst.put_u32(begin);
                dst.put(&data[..]);
            }
            PeerMessage::Cancel {
                index,
                begin,
                length,
                            
            } => {
                dst.put_u32(13);
                dst.put_u8(8);
                dst.put_u32(index);
                dst.put_u32(begin);
                dst.put_u32(length);
            }
            // Handle encoding for extended messages
            PeerMessage::Extended(payload) => {
                dst.put_u32(1 + payload.len() as u32);
                dst.put_u8(20);
                dst.put(&payload[..]);
            }
        }
        Ok(())
    }
}
