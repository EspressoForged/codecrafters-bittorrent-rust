use std::net::SocketAddr;
use std::path::PathBuf;

use clap::{Parser, Subcommand};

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
    /// Parses a .torrent file and prints its metadata.
    Info {
        /// The path to the .torrent file.
        path: PathBuf,
    },
    /// Fetches the list of peers from the torrent's tracker.
    Peers {
        /// The path to the .torrent file.
        path: PathBuf,
    },
    /// Performs a handshake with a peer.
    Handshake {
        /// The path to the .torrent file.
        path: PathBuf,
        /// The address of the peer to connect to, in <ip>:<port> format.
        peer_addr: SocketAddr,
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
