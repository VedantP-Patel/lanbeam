use thiserror::Error;

/// Unified error type for LANBeam protocol, transport, and filesystem operations.
#[derive(Debug, Error)]
pub enum LanBeamError {
    #[error("Authentication failed: invalid pairing PIN or peer mismatch")]
    AuthFailed,

    #[error("Insufficient disk space: need {needed} bytes, only {available} bytes available")]
    InsufficientSpace { needed: u64, available: u64 },

    #[error("File exceeds 4 GiB FAT32 filesystem limit ({size} bytes): {path}")]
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

    #[error("Protocol error: {0}")]
    Protocol(String),

    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
}

pub type Result<T> = std::result::Result<T, LanBeamError>;
