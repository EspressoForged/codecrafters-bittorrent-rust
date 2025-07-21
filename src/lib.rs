use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use serde_bencode::value::Value as BencodeValue;
use serde_json::Value as JsonValue;
use tracing::info;

/// The top-level command-line interface for the BitTorrent client.
#[derive(Parser, Debug)]
#[command(author, version, about, long_about = None)]
pub struct Cli {
    #[command(subcommand)]
    pub command: Command,
}

/// An enumeration of all possible subcommands the application can execute.
#[derive(Subcommand, Debug)]
pub enum Command {
    /// Decodes a bencoded value into a JSON string.
    Decode {
        /// The bencoded value to decode.
        value: String,
    },
}

/// The main configuration object, derived from the parsed CLI arguments.
#[derive(Debug)]
pub struct Config {
    pub command: Command,
}

impl From<Cli> for Config {
    fn from(cli: Cli) -> Self {
        Self {
            command: cli.command,
        }
    }
}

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
            Command::Decode { value } => {
                let bencode_value: BencodeValue = serde_bencode::from_bytes(value.as_bytes())?;
                let json_value = bencode_to_json_value(bencode_value)?;
                let json_output = serde_json::to_string(&json_value)?;
                println!("{json_output}",);
            }
        }

        info!("Orchestrator shutting down.");
        Ok(())
    }
}

/// The main entry point for the library. It takes the parsed CLI arguments,
/// creates an Orchestrator, and runs it.
pub async fn run_client(cli: Cli) -> Result<()> {
    let config = Config::from(cli);
    let mut orchestrator = Orchestrator::new(config);
    orchestrator.run().await?;
    Ok(())
}
