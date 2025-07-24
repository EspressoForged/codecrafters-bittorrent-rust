//! The Storage Service is responsible for all disk I/O.

use crate::{
    messages::{
        CommandRxFromOrchestratorForStorage, CommandToStorage, EventFromStorage, EventTxFromStorage,
    },
    torrent::TorrentMetadata,
};
use anyhow::Result;
use std::path::PathBuf;
use tokio::{fs::File, io::AsyncSeekExt, io::AsyncWriteExt};
use tracing::{info, warn};

pub struct StorageService {
    /// Receives commands from the Orchestrator.
    command_rx: CommandRxFromOrchestratorForStorage,
    /// Sends events to the Orchestrator.
    event_tx: EventTxFromStorage,
    /// A handle to the output file.
    output_file: File,
    /// The length of each piece in bytes.
    piece_length: usize,
}

impl StorageService {
    pub async fn new(
        command_rx: CommandRxFromOrchestratorForStorage,
        event_tx: EventTxFromStorage,
        output_path: &PathBuf,
        metadata: &TorrentMetadata,
    ) -> Result<Self> {
        let output_file = File::create(output_path).await?;
        // Pre-allocate the file to its full size to prevent fragmentation.
        output_file.set_len(metadata.info.length as u64).await?;

        Ok(Self {
            command_rx,
            event_tx,
            output_file,
            piece_length: metadata.info.piece_length,
        })
    }

    /// The main loop for the Storage Service.
    pub async fn run(&mut self) -> Result<()> {
        info!("StorageService started.");

        while let Some(command) = self.command_rx.recv().await {
            match command {
                CommandToStorage::WritePiece { index, data } => {
                    let offset = (index * self.piece_length) as u64;
                    if let Err(e) = self.write_at(offset, &data).await {
                        warn!("Failed to write piece {index}: {e}");
                    } else {
                        info!("Successfully wrote piece {index} to disk.");
                        self.event_tx
                            .send(EventFromStorage::PieceWritten(index))
                            .await?;
                    }
                }
            }
        }

        info!("StorageService shutting down.");
        Ok(())
    }

    /// Seeks to a specific offset and writes the given data.
    async fn write_at(&mut self, offset: u64, data: &[u8]) -> Result<()> {
        self.output_file
            .seek(std::io::SeekFrom::Start(offset))
            .await?;
        self.output_file.write_all(data).await?;
        Ok(())
    }
}
