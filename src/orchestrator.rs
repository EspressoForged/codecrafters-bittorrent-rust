use crate::{
    cli::{Cli, Command, Config},
    torrent::TorrentMetadata,
    utils::hex,
};
use anyhow::{anyhow, Context, Result};
use serde_bencode::value::Value as BencodeValue;
use serde_json::Value as JsonValue;
use sha1::{Digest, Sha1};
use std::path::PathBuf;
use tracing::info;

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
            Command::Info { path } => self
                .handle_info_command(path)
                .with_context(|| format!("Failed to process .torrent file: {}", path.display()))?,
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
}

/// The main entry point for the library.
pub async fn run_client(cli: Cli) -> Result<()> {
    let config = Config::from(cli);
    let mut orchestrator = Orchestrator::new(config);
    orchestrator.run().await?;
    Ok(())
}
