use thiserror::Error;

/// Formats a byte count into human-readable units (GiB / MiB / KiB / B).
pub fn format_human_bytes(bytes: u64) -> String {
    const KIB: f64 = 1024.0;
    const MIB: f64 = KIB * 1024.0;
    const GIB: f64 = MIB * 1024.0;
    const TIB: f64 = GIB * 1024.0;
    let b = bytes as f64;
    if b >= TIB {
        format!("{:.2} TiB", b / TIB)
    } else if b >= GIB {
        format!("{:.2} GiB", b / GIB)
    } else if b >= MIB {
        format!("{:.2} MiB", b / MIB)
    } else if b >= KIB {
        format!("{:.1} KiB", b / KIB)
    } else {
        format!("{bytes} B")
    }
}

fn format_space_msg(needed: u64, available: u64) -> String {
    let deficit = needed.saturating_sub(available);
    format!(
        "need {}, only {} available (short by {})",
        format_human_bytes(needed),
        format_human_bytes(available),
        format_human_bytes(deficit)
    )
}

/// Unified error type for LANBeam protocol, transport, and filesystem operations.
#[derive(Debug, Error)]
pub enum LanBeamError {
    #[error("Authentication failed: invalid pairing PIN or peer mismatch")]
    AuthFailed,

    #[error("Insufficient disk space: {}", format_space_msg(*.needed, *.available))]
    InsufficientSpace { needed: u64, available: u64 },

    #[error("File exceeds 4 GiB FAT32 filesystem limit ({}): {path}", format_human_bytes(*.size))]
    Fat32LimitExceeded { path: String, size: u64 },

    #[error("Integrity check failed on {context}: expected {expected}, got {actual}")]
    IntegrityMismatch {
        context: String,
        expected: String,
        actual: String,
    },

    #[error("Unsafe or invalid relative path rejected: {0}")]
    UnsafePath(String),

    #[error("Transfer rejected by peer")]
    Rejected,

    #[error("Peer unreachable: {0}")]
    PeerUnreachable(String),

    #[error("QUIC transport dropped ({0})")]
    TransientTransport(String),

    #[error("Protocol error: {0}")]
    Protocol(String),

    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
}

impl LanBeamError {
    /// Returns `true` when the failure looks like a recoverable QUIC/UDP path or offload drop
    /// rather than an explicit peer rejection (wrong PIN, insufficient space, FAT32 limit).
    pub fn is_transient_quic_drop(&self) -> bool {
        matches!(self, Self::TransientTransport(_))
    }
}

pub type Result<T> = std::result::Result<T, LanBeamError>;
