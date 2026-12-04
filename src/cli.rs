use std::path::PathBuf;

use clap::{Parser, Subcommand, ValueEnum};

use crate::manifest::ConflictPolicy;
use crate::transport::CongestionMode;

#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum ConflictArg {
    Rename,
    Overwrite,
    Skip,
}

impl From<ConflictArg> for ConflictPolicy {
    fn from(value: ConflictArg) -> Self {
        match value {
            ConflictArg::Rename => ConflictPolicy::Rename,
            ConflictArg::Overwrite => ConflictPolicy::Overwrite,
            ConflictArg::Skip => ConflictPolicy::Skip,
        }
    }
}

#[derive(Debug, Parser)]
#[command(
    name = "lanbeam",
    version,
    about = "Zero-install high-speed direct LAN & Ethernet file transfer (QUIC + Embedded Web UI)"
)]
pub struct Cli {
    #[command(subcommand)]
    pub command: Option<Commands>,
}

#[derive(Debug, Subcommand)]
pub enum Commands {
    /// Send files or folders to a discovered peer or IP address
    Send {
        /// Files or directories to send
        #[arg(required = true)]
        paths: Vec<PathBuf>,
        /// Target peer hostname, peer ID, or IP address (optional if only 1 peer or interactive)
        #[arg(short, long)]
        to: Option<String>,
        /// Target QUIC port (used with direct IP if discovery wasn't used)
        #[arg(short, long, default_value_t = 53319)]
        port: u16,
        /// Pairing PIN (6 digits, e.g. 482-915)
        #[arg(long)]
        pin: Option<String>,
        /// Number of parallel QUIC streams
        #[arg(short, long, default_value_t = 16)]
        streams: usize,
        /// Disable adaptive LZ4 compression
        #[arg(long)]
        no_compress: bool,
        /// QUIC congestion control algorithm
        #[arg(long, value_enum, default_value_t = CongestionMode::Cubic)]
        cc: CongestionMode,
        /// Number of parallel QUIC connections (auto: 6 for >=64 MiB, else 1)
        #[arg(long)]
        conns: Option<usize>,
        /// Skip files that already exist identically on the receiver (matching size and mtime)
        #[arg(long)]
        skip_identical: bool,
        /// Safe UDP mode: disable Windows GSO/USO and PMTU probing (1200-byte MTU) for problematic NIC/filter drivers
        #[arg(long)]
        no_gso: bool,
    },

    /// Receive files over QUIC from a sender on the LAN / Direct Ethernet
    Receive {
        /// Output directory (defaults to ./lanbeam-received)
        #[arg(short, long, default_value = "./lanbeam-received")]
        out: PathBuf,
        /// QUIC listen port
        #[arg(short, long, default_value_t = 53319)]
        port: u16,
        /// Pairing PIN (auto-generated if omitted)
        #[arg(long)]
        pin: Option<String>,
        /// How to handle existing files with the same name
        #[arg(long, value_enum, default_value_t = ConflictArg::Rename)]
        conflict: ConflictArg,
        /// QUIC congestion control algorithm
        #[arg(long, value_enum, default_value_t = CongestionMode::Cubic)]
        cc: CongestionMode,
    },

    /// Launch embedded Web UI + QUIC receiver (default when double-clicked)
    Web {
        /// Preferred HTTP Web UI port
        #[arg(long, default_value_t = 8080)]
        port: u16,
        /// Preferred QUIC listen port
        #[arg(long, default_value_t = 53319)]
        quic_port: u16,
        /// Output directory for received/uploaded files (defaults to saved folder or ./lanbeam-received)
        #[arg(short, long)]
        out: Option<PathBuf>,
        /// Pairing PIN for native QUIC peers (auto-generated if omitted)
        #[arg(long)]
        pin: Option<String>,
        /// Do not auto-open browser on startup
        #[arg(long)]
        no_open: bool,
        /// QUIC congestion control algorithm
        #[arg(long, value_enum, default_value_t = CongestionMode::Cubic)]
        cc: CongestionMode,
    },

    /// Scan and list active LAN / Direct-Ethernet peers and local NICs
    Peers {
        /// Scan duration in seconds
        #[arg(short, long, default_value_t = 4)]
        timeout_secs: u64,
    },

    /// Run a zero-disk synthetic QUIC link speed benchmark against a peer
    Bench {
        /// Target peer hostname, peer ID, or IP address (optional if only 1 external peer)
        #[arg(short, long)]
        to: Option<String>,
        /// Target QUIC port (used with direct IP if discovery wasn't used)
        #[arg(short, long, default_value_t = 53319)]
        port: u16,
        /// Amount of synthetic data to stream in MiB
        #[arg(long, default_value_t = 256)]
        mb: u64,
        /// Pairing PIN (6 digits, e.g. 482-915)
        #[arg(long)]
        pin: Option<String>,
        /// Number of persistent parallel QUIC streams
        #[arg(short, long, default_value_t = 8)]
        streams: usize,
        /// QUIC congestion control algorithm
        #[arg(long, value_enum, default_value_t = CongestionMode::Cubic)]
        cc: CongestionMode,
        /// Number of parallel QUIC connections
        #[arg(long, default_value_t = 6)]
        conns: usize,
        /// Safe UDP mode: disable UDP Segmentation Offload (GSO/USO) and PMTU probing
        #[arg(long)]
        no_gso: bool,
    },
}
