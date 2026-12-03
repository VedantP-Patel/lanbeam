use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::time::UNIX_EPOCH;

use ignore::WalkBuilder;
use serde::{Deserialize, Serialize};

use crate::error::{LanBeamError, Result};

/// Files smaller than 256 KiB are packed into micro-bundles (Lane B) to eliminate per-file syscall overhead.
pub const SMALL_FILE_THRESHOLD: u64 = 256 * 1024;
/// Maximum uncompressed payload per micro-bundle (4 MiB).
pub const MICRO_BUNDLE_TARGET_BYTES: u64 = 4 * 1024 * 1024;
/// Maximum file count per micro-bundle so thousands of tiny files fan out across all parallel workers.
pub const MICRO_BUNDLE_MAX_FILES: usize = 128;

/// Conflict resolution strategy when destination file already exists with different content.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ConflictPolicy {
    Rename,
    Overwrite,
    Skip,
}

/// Metadata for a single file in the transfer batch.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FileMeta {
    pub id: u32,
    /// Sanitized POSIX-style relative path (e.g. `photos/trip/img.jpg`).
    pub rel_path: String,
    pub size: u64,
    pub chunk_size: u32,
    pub mtime_secs: i64,
    /// True if file is a candidate for adaptive LZ4 compression.
    pub try_compress: bool,
    /// Local source path (sender-only, not serialized over wire).
    #[serde(skip)]
    pub source_path: PathBuf,
}

impl FileMeta {
    pub fn total_chunks(&self) -> u32 {
        if self.size == 0 {
            0
        } else {
            self.size.div_ceil(self.chunk_size as u64) as u32
        }
    }
}

/// Wire-transmitted batch header sent immediately after SPAKE2 (<50ms startup, zero pre-hash stall).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TransferManifest {
    pub large_files: Vec<FileMeta>,
    pub small_files: Vec<FileMeta>,
    pub total_bytes: u64,
    pub max_single_file: u64,
    pub skipped_symlinks: usize,
}

/// Chooses optimal chunk size based on file size (512 KiB -> 2 MiB -> 4 MiB).
pub fn adaptive_chunk_size(size: u64) -> u32 {
    if size < 10 * 1024 * 1024 {
        512 * 1024
    } else if size < 256 * 1024 * 1024 {
        2 * 1024 * 1024
    } else {
        4 * 1024 * 1024
    }
}

/// Returns `false` for formats that are already compressed so we don't waste CPU.
pub fn should_try_compress(path: &Path) -> bool {
    let Some(ext) = path.extension().and_then(|e| e.to_str()) else {
        return true;
    };
    !matches!(
        ext.to_ascii_lowercase().as_str(),
        "zip"
            | "7z"
            | "gz"
            | "tgz"
            | "bz2"
            | "xz"
            | "zst"
            | "lz4"
            | "br"
            | "rar"
            | "cab"
            | "iso"
            | "dmg"
            | "msi"
            | "deb"
            | "rpm"
            | "apk"
            | "ipa"
            | "jar"
            | "whl"
            | "mp4"
            | "m4v"
            | "mkv"
            | "avi"
            | "mov"
            | "webm"
            | "hevc"
            | "mp3"
            | "m4a"
            | "aac"
            | "ogg"
            | "opus"
            | "flac"
            | "jpg"
            | "jpeg"
            | "png"
            | "gif"
            | "webp"
            | "avif"
            | "heic"
            | "pdf"
            | "docx"
            | "xlsx"
            | "pptx"
            | "woff"
            | "woff2"
            | "exe"
            | "dll"
            | "qcow2"
            | "vmdk"
            | "sqlite"
            | "db"
    )
}

/// Adaptive LZ4 probe: compresses `data` with `lz4_flex`; returns `None` if savings < 10%.
pub fn adaptive_lz4_compress(data: &[u8]) -> Option<Vec<u8>> {
    if data.len() < 128 {
        return None;
    }
    let probe_len = data.len().min(64 * 1024);
    let probe_out = lz4_flex::compress_prepend_size(&data[..probe_len]);
    if probe_out.len() >= (probe_len * 9) / 10 {
        return None;
    }
    if probe_len == data.len() {
        return Some(probe_out);
    }
    let full_out = lz4_flex::compress_prepend_size(data);
    if full_out.len() < (data.len() * 9) / 10 {
        Some(full_out)
    } else {
        None
    }
}

fn is_windows_reserved(stem: &str) -> bool {
    let upper = stem.to_ascii_uppercase();
    matches!(
        upper.as_str(),
        "CON"
            | "PRN"
            | "AUX"
            | "NUL"
            | "COM1"
            | "COM2"
            | "COM3"
            | "COM4"
            | "COM5"
            | "COM6"
            | "COM7"
            | "COM8"
            | "COM9"
            | "LPT1"
            | "LPT2"
            | "LPT3"
            | "LPT4"
            | "LPT5"
            | "LPT6"
            | "LPT7"
            | "LPT8"
            | "LPT9"
    )
}

fn sanitize_segment(seg: &str) -> String {
    let mut cleaned: String = seg
        .chars()
        .map(|c| match c {
            '<' | '>' | ':' | '"' | '/' | '\\' | '|' | '?' | '*' => '_',
            c if (c as u32) < 0x20 || ((c as u32) >= 0x80 && (c as u32) <= 0x9F) => '_',
            _ => c,
        })
        .collect();
    while cleaned.ends_with('.') || cleaned.ends_with(' ') {
        cleaned.pop();
    }
    if cleaned.is_empty() {
        cleaned = "_".to_string();
    }
    let stem = cleaned.split('.').next().unwrap_or(&cleaned);
    if is_windows_reserved(stem) {
        cleaned = format!("_{cleaned}");
    }
    if cleaned.len() > 240 {
        let mut end = 240;
        while !cleaned.is_char_boundary(end) {
            end -= 1;
        }
        cleaned.truncate(end);
        while cleaned.ends_with('.') || cleaned.ends_with(' ') {
            cleaned.pop();
        }
        if cleaned.is_empty() {
            cleaned = "_".to_string();
        }
    }
    cleaned
}

/// Sanitizes an untrusted relative path from a peer, rejecting `..` or absolute/drive components,
/// escaping Windows reserved names (`CON`, `NUL`, etc.), and stripping illegal characters.
pub fn sanitize_rel_path(raw: &str) -> Result<PathBuf> {
    let trimmed = raw.trim();
    if trimmed.starts_with('/') || trimmed.starts_with('\\') {
        return Err(LanBeamError::UnsafePath(raw.to_string()));
    }
    // Reject Windows drive-letter prefixes like `C:\...` or `C:/...`
    let bytes = trimmed.as_bytes();
    if bytes.len() >= 3 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':' && (bytes[2] == b'\\' || bytes[2] == b'/') {
        return Err(LanBeamError::UnsafePath(raw.to_string()));
    }

    let mut out = PathBuf::new();
    for seg in trimmed.split(['/', '\\']) {
        if seg.is_empty() || seg == "." {
            continue;
        }
        if seg == ".." {
            return Err(LanBeamError::UnsafePath(raw.to_string()));
        }
        out.push(sanitize_segment(seg));
    }
    if out.as_os_str().is_empty() {
        return Err(LanBeamError::UnsafePath(raw.to_string()));
    }
    Ok(out)
}

/// Builds a `TransferManifest` from one or more input file/folder paths using parallel `ignore` walking.
pub fn build_manifest(inputs: &[PathBuf]) -> Result<TransferManifest> {
    let mut large_files = Vec::new();
    let mut small_files = Vec::new();
    let mut total_bytes: u64 = 0;
    let mut max_single_file: u64 = 0;
    let mut skipped_symlinks: usize = 0;
    let mut seen_rel_lower: HashSet<String> = HashSet::new();
    let mut next_id: u32 = 0;

    for input in inputs {
        if !input.exists() {
            return Err(LanBeamError::Io(std::io::Error::new(
                std::io::ErrorKind::NotFound,
                format!("Input path not found: {}", input.display()),
            )));
        }

        if input.is_file() {
            let meta = std::fs::metadata(input)?;
            let name = input
                .file_name()
                .map(|n| n.to_string_lossy().to_string())
                .unwrap_or_else(|| "file".to_string());
            let rel = deduplicate_rel_name(&sanitize_rel_path(&name)?.to_string_lossy().replace('\\', "/"), &mut seen_rel_lower);
            let entry = make_file_meta(next_id, rel, meta.len(), mtime_secs(&meta), input.clone());
            next_id += 1;
            total_bytes += entry.size;
            max_single_file = max_single_file.max(entry.size);
            if entry.size > 0 && entry.size < SMALL_FILE_THRESHOLD {
                small_files.push(entry);
            } else {
                large_files.push(entry);
            }
        } else {
            let root_name = input
                .file_name()
                .map(|n| n.to_string_lossy().to_string())
                .or_else(|| {
                    std::fs::canonicalize(input)
                        .ok()
                        .and_then(|c| c.file_name().map(|n| n.to_string_lossy().to_string()))
                })
                .unwrap_or_else(|| "folder".to_string());

            let walker = WalkBuilder::new(input)
                .hidden(false)
                .git_ignore(false)
                .git_global(false)
                .git_exclude(false)
                .ignore(false)
                .follow_links(false)
                .build();

            for result in walker {
                let dent = match result {
                    Ok(d) => d,
                    Err(_) => continue,
                };
                if dent.path_is_symlink() {
                    skipped_symlinks += 1;
                    continue;
                }
                let Ok(ft) = dent.file_type().ok_or(()) else {
                    continue;
                };
                if !ft.is_file() {
                    continue;
                }
                let Ok(meta) = dent.metadata() else {
                    continue;
                };
                let rel_to_input = dent.path().strip_prefix(input).unwrap_or(dent.path());
                let raw_rel = format!(
                    "{}/{}",
                    root_name,
                    rel_to_input.to_string_lossy().replace('\\', "/")
                );
                let sanitized = sanitize_rel_path(&raw_rel)?
                    .to_string_lossy()
                    .replace('\\', "/");
                let rel = deduplicate_rel_name(&sanitized, &mut seen_rel_lower);
                let entry = make_file_meta(
                    next_id,
                    rel,
                    meta.len(),
                    mtime_secs(&meta),
                    dent.path().to_path_buf(),
                );
                next_id += 1;
                total_bytes += entry.size;
                max_single_file = max_single_file.max(entry.size);
                if entry.size > 0 && entry.size < SMALL_FILE_THRESHOLD {
                    small_files.push(entry);
                } else {
                    large_files.push(entry);
                }
            }
        }
    }

    Ok(TransferManifest {
        large_files,
        small_files,
        total_bytes,
        max_single_file,
        skipped_symlinks,
    })
}

fn make_file_meta(
    id: u32,
    rel_path: String,
    size: u64,
    mtime_secs: i64,
    source_path: PathBuf,
) -> FileMeta {
    let try_compress = size > 0 && should_try_compress(&source_path);
    FileMeta {
        id,
        rel_path,
        size,
        chunk_size: adaptive_chunk_size(size),
        mtime_secs,
        try_compress,
        source_path,
    }
}

fn mtime_secs(meta: &std::fs::Metadata) -> i64 {
    meta.modified()
        .ok()
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

/// Prevents case-insensitive filename collisions (e.g. `Foo.txt` + `foo.txt` from Linux -> Windows).
fn deduplicate_rel_name(rel: &str, seen_lower: &mut HashSet<String>) -> String {
    if seen_lower.insert(rel.to_ascii_lowercase()) {
        return rel.to_string();
    }
    let p = Path::new(rel);
    let parent = p.parent().map(|x| x.to_string_lossy().replace('\\', "/")).unwrap_or_default();
    let stem = p.file_stem().map(|x| x.to_string_lossy().to_string()).unwrap_or_else(|| "file".to_string());
    let ext = p.extension().map(|x| format!(".{}", x.to_string_lossy())).unwrap_or_default();
    let mut idx = 1usize;
    loop {
        let candidate = if parent.is_empty() {
            format!("{stem}_{idx}{ext}")
        } else {
            format!("{parent}/{stem}_{idx}{ext}")
        };
        if seen_lower.insert(candidate.to_ascii_lowercase()) {
            return candidate;
        }
        idx += 1;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sanitize_rejects_traversal_and_escapes_reserved() {
        assert!(sanitize_rel_path("../secret.txt").is_err());
        assert!(sanitize_rel_path("/etc/passwd").is_err());
        assert!(sanitize_rel_path("C:\\Windows\\win.ini").is_err());

        let safe = sanitize_rel_path("dir/CON.txt").unwrap();
        assert_eq!(safe.to_string_lossy().replace('\\', "/"), "dir/_CON.txt");

        let safe_chars = sanitize_rel_path("a:b*c?.txt ").unwrap();
        assert_eq!(safe_chars.to_string_lossy(), "a_b_c_.txt");
    }

    #[test]
    fn adaptive_lz4_skips_incompressible_and_compresses_text() {
        let zeros = vec![b'A'; 128 * 1024];
        assert!(adaptive_lz4_compress(&zeros).is_some());

        let mut pseudo_random = vec![0u8; 128 * 1024];
        rand::RngCore::fill_bytes(&mut rand::thread_rng(), &mut pseudo_random);
        assert!(adaptive_lz4_compress(&pseudo_random).is_none());
    }

    #[test]
    fn sanitize_truncates_multibyte_utf8_without_panic() {
        let long_emoji = format!("{}.txt", "🚀".repeat(100));
        let safe = sanitize_rel_path(&long_emoji).unwrap();
        let s = safe.to_string_lossy();
        assert!(s.len() <= 240);
        assert!(!s.is_empty());
    }
}
