use clap::{Parser, Subcommand};
use std::net::SocketAddr;
use std::path::PathBuf;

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
    /// Downloads a specific piece from a torrent and saves it to a file.
    #[command(name = "download_piece")]
    DownloadPiece {
        /// Path to the output file.
        #[arg(short, long)]
        output: PathBuf,
        /// The path to the .torrent file.
        path: PathBuf,
        /// The zero-based index of the piece to download.
        piece_index: usize,
    },
    /// Downloads the contents of a .torrent file.
    Download {
        /// Path to the output file or directory.
        #[arg(short, long)]
        output: PathBuf,
        /// The path to the .torrent file.
        path: PathBuf,
    },
    /// Parses a magnet link and prints its info hash and tracker URL.
    #[command(name = "magnet_parse")]
    MagnetParse {
        /// The magnet link URI.
        #[arg(name = "magnet-link")]
        magnet_link: String,
    },
    /// Parses a magnet link to perform an extended handshake with a peer.
    #[command(name = "magnet_handshake")]
    MagnetHandshake {
        /// The magnet link URI.
        #[arg(name = "magnet-link")]
        magnet_link: String,
    },
    /// Fetches torrent metadata from peers using a magnet link.
    #[command(name = "magnet_info")]
    MagnetInfo {
        /// The magnet link URI.
        #[arg(name = "magnet-link")]
        magnet_link: String,
    },
    /// Downloads a piece using a magnet link by first fetching its metadata.
    #[command(name = "magnet_download_piece")]
    MagnetDownloadPiece {
        /// Path to the output file.
        #[arg(short, long)]
        output: PathBuf,
        /// The magnet link URI.
        #[arg(name = "magnet-link")]
        magnet_link: String,
        /// The zero-based index of the piece to download.
        piece_index: usize,
    },
    /// Downloads the contents of a torrent using a magnet link.
    #[command(name = "magnet_download")]
    MagnetDownload {
        /// Path to the output file or directory.
        #[arg(short, long)]
        output: PathBuf,
        /// The magnet link URI.
        #[arg(name = "magnet-link")]
        magnet_link: String,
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
