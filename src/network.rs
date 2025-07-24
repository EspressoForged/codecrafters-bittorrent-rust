//! The Network Service is responsible for managing all peer connections.
use std::collections::HashMap;
use std::net::SocketAddr;

use anyhow::{Context, Result};
use futures::{stream::StreamExt, SinkExt};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    sync::mpsc,
};
use tokio_util::codec::Framed;
use tracing::{info, warn};

use crate::{
    messages::{
        CommandRxFromOrchestrator, CommandToNetwork, EventFromNetwork, EventTxFromNetwork, PeerId,
    },
    pwp::{BitTorrentCodec, PeerMessage},
    utils::{build_handshake_message, generate_peer_id},
};

/// The main struct for the Network Service.
pub struct NetworkService {
    /// Receives commands from the Orchestrator.
    command_rx: CommandRxFromOrchestrator,
    /// Sends events back to the Orchestrator.
    event_tx: EventTxFromNetwork,
    /// The info hash of the torrent being downloaded.
    info_hash: [u8; 20],
    /// This client's unique peer ID.
    peer_id: [u8; 20],
    /// A counter to generate unique internal IDs for each peer session.
    next_peer_id: usize,
    /// A map from internal PeerIds to the send half of a channel for sending
    /// messages to that specific peer actor.
    peers: HashMap<PeerId, mpsc::Sender<PeerMessage>>,
}

impl NetworkService {
    pub fn new(
        command_rx: CommandRxFromOrchestrator,
        event_tx: EventTxFromNetwork,
        info_hash: [u8; 20],
        peer_id: [u8; 20],
    ) -> Self {
        Self {
            command_rx,
            event_tx,
            info_hash,
            peer_id,
            next_peer_id: 0,
            peers: HashMap::new(),
        }
    }

    /// The main loop for the Network Service. It listens for commands from the
    /// Orchestrator and manages the lifecycle of peer actors.
    pub async fn run(&mut self) -> Result<()> {
        info!("NetworkService started.");

        while let Some(command) = self.command_rx.recv().await {
            match command {
                CommandToNetwork::ConnectToPeer(addr) => {
                    let peer_id = PeerId(self.next_peer_id);
                    self.next_peer_id += 1;

                    let (msg_tx, msg_rx) = mpsc::channel(32);
                    self.peers.insert(peer_id, msg_tx);

                    // Spawn a new, independent task to manage the connection with this peer.
                    tokio::spawn(peer_actor(
                        peer_id,
                        addr,
                        self.info_hash,
                        self.peer_id,
                        self.event_tx.clone(),
                        msg_rx,
                    ));
                }
                CommandToNetwork::SendMessage(peer_id, msg) => {
                    if let Some(peer_tx) = self.peers.get(&peer_id) {
                        // Forward the message to the correct peer actor.
                        if let Err(e) = peer_tx.send(msg).await {
                            warn!("Failed to send message to peer {peer_id:?}: {e}");
                        }
                    } else {
                        warn!("Attempted to send message to disconnected peer {peer_id:?}");
                    }
                }
            }
        }

        info!("NetworkService shutting down.");
        Ok(())
    }
}

/// An "actor" task that manages a single, stateful peer connection.
async fn peer_actor(
    id: PeerId,
    addr: SocketAddr,
    info_hash: [u8; 20],
    peer_id: [u8; 20],
    event_tx: EventTxFromNetwork, // Takes ownership of the cloned sender
    mut msg_rx: mpsc::Receiver<PeerMessage>,
) {
    info!("Peer actor for {addr} started with id {id:?}.");

    // The cleanup logic ensures that a `PeerDisconnected` event is always sent,
    // even if the actor fails unexpectedly.
    let cleanup = |id, event_tx: EventTxFromNetwork| async move {
        let _ = event_tx.send(EventFromNetwork::PeerDisconnected(id)).await;
        info!("Peer actor for {id:?} at {addr} finished.");
    };

    if let Err(e) = peer_actor_logic(id, addr, info_hash, peer_id, &event_tx, &mut msg_rx).await {
        warn!("Peer actor for {addr} failed: {e}");
    }

    cleanup(id, event_tx).await;
}

/// The core logic for a peer actor, handling the connection and message loop.
async fn peer_actor_logic(
    id: PeerId,
    addr: SocketAddr,
    info_hash: [u8; 20],
    peer_id: [u8; 20],
    event_tx: &EventTxFromNetwork,
    msg_rx: &mut mpsc::Receiver<PeerMessage>,
) -> Result<()> {
    let mut stream = TcpStream::connect(addr)
        .await
        .context("Failed to connect to peer")?;

    // Perform the BitTorrent handshake.
    let handshake_msg = build_handshake_message(&info_hash, &peer_id);
    stream
        .write_all(&handshake_msg)
        .await
        .context("Failed to send handshake")?;
    let mut response_buffer = [0u8; 68];
    stream
        .read_exact(&mut response_buffer)
        .await
        .context("Failed to read handshake response")?;
    if response_buffer[28..48] != info_hash {
        return Err(anyhow::anyhow!("Handshake info hash mismatch"));
    }

    // If the handshake is successful, notify the Orchestrator.
    event_tx
        .send(EventFromNetwork::PeerConnected(id, addr))
        .await?;
    let mut framed = Framed::new(stream, BitTorrentCodec);

    // Enter the main message loop.
    loop {
        tokio::select! {
            // biased ensures we prioritize sending messages over receiving
            // to prevent deadlocks where both peers are waiting to send.
            biased;

            // 1. Receive messages from the Orchestrator to send to the peer.
            Some(msg_to_send) = msg_rx.recv() => {
                framed.send(msg_to_send).await?;
            }

            // 2. Read messages from the peer's TCP socket.
            Some(result) = framed.next() => {
                match result {
                    Ok(msg) => {
                        // Forward the received message to the Orchestrator.
                        event_tx.send(EventFromNetwork::MessageReceived(id, msg)).await?;
                    }
                    Err(e) => {
                        warn!("Error reading message from peer {id:?}: {e}");
                        return Err(e);
                    }
                }
            }

            // If both channels are closed, the loop will exit.
            else => {
                info!("Both channels for peer {id:?} closed. Exiting actor.");
                break;
            }
        }
    }
    Ok(())
}
