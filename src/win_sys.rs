use std::path::{Path, PathBuf};

/// Converts a path into a Windows `\\?\` extended-length path when needed to bypass `MAX_PATH` (260),
/// lexically normalizing `.`, `..`, and `/` separators (which Win32 verbatim paths do not normalize).
pub fn to_extended_path(path: &Path) -> PathBuf {
    #[cfg(windows)]
    {
        let s_raw = path.to_string_lossy();
        if s_raw.starts_with(r"\\?\") {
            return path.to_path_buf();
        }
        let abs = if path.is_absolute() {
            path.to_path_buf()
        } else {
            std::env::current_dir()
                .map(|cwd| cwd.join(path))
                .unwrap_or_else(|_| path.to_path_buf())
        };
        let mut normalized = PathBuf::new();
        for comp in abs.components() {
            match comp {
                std::path::Component::Prefix(_) | std::path::Component::RootDir => {
                    normalized.push(comp.as_os_str());
                }
                std::path::Component::CurDir => {}
                std::path::Component::ParentDir => {
                    if matches!(
                        normalized.components().next_back(),
                        Some(std::path::Component::Normal(_))
                    ) {
                        normalized.pop();
                    }
                }
                std::path::Component::Normal(c) => normalized.push(c),
            }
        }
        let s = normalized.to_string_lossy();
        if s.starts_with(r"\\?\") {
            normalized
        } else if let Some(rest) = s.strip_prefix(r"\\") {
            PathBuf::from(format!(r"\\?\UNC\{rest}"))
        } else {
            PathBuf::from(format!(r"\\?\{s}"))
        }
    }
    #[cfg(not(windows))]
    {
        path.to_path_buf()
    }
}

/// RAII guard that requests 1 ms OS timer resolution (for smooth QUIC pacing) and prevents
/// Windows idle sleep while an active file transfer is running.
pub struct TransferPowerAndTimerGuard {
    _private: (),
}

impl TransferPowerAndTimerGuard {
    pub fn acquire() -> Self {
        #[cfg(windows)]
        unsafe {
            timeBeginPeriod(1);
            SetThreadExecutionState(ES_CONTINUOUS | ES_SYSTEM_REQUIRED);
        }
        Self { _private: () }
    }
}

impl Drop for TransferPowerAndTimerGuard {
    fn drop(&mut self) {
        #[cfg(windows)]
        unsafe {
            SetThreadExecutionState(ES_CONTINUOUS);
            timeEndPeriod(1);
        }
    }
}

#[cfg(windows)]
const ES_CONTINUOUS: u32 = 0x8000_0000;
#[cfg(windows)]
const ES_SYSTEM_REQUIRED: u32 = 0x0000_0001;

#[cfg(windows)]
#[link(name = "winmm")]
unsafe extern "system" {
    fn timeBeginPeriod(uPeriod: u32) -> u32;
    fn timeEndPeriod(uPeriod: u32) -> u32;
}

#[cfg(windows)]
#[link(name = "kernel32")]
unsafe extern "system" {
    fn SetThreadExecutionState(esFlags: u32) -> u32;
    fn SetFileInformationByHandle(
        hFile: isize,
        FileInformationClass: i32,
        lpFileInformation: *const std::ffi::c_void,
        dwBufferSize: u32,
    ) -> i32;
}

#[cfg(windows)]
#[link(name = "ws2_32")]
unsafe extern "system" {
    fn WSAIoctl(
        s: usize,
        dwIoControlCode: u32,
        lpvInBuffer: *const std::ffi::c_void,
        cbInBuffer: u32,
        lpvOutBuffer: *mut std::ffi::c_void,
        cbOutBuffer: u32,
        lpcbBytesReturned: *mut u32,
        lpOverlapped: *mut std::ffi::c_void,
        lpCompletionRoutine: *const std::ffi::c_void,
    ) -> i32;
}

/// Disables Winsock `SIO_UDP_CONNRESET` (WSAECONNRESET 10054) on Windows UDP sockets so
/// ICMP Port Unreachable responses from closed peers do not disrupt live QUIC/discovery sockets.
pub fn disable_udp_connreset(socket: &std::net::UdpSocket) {
    #[cfg(windows)]
    {
        use std::os::windows::io::AsRawSocket;
        const SIO_UDP_CONNRESET: u32 = 2550136844u32;
        let enable: u32 = 0;
        let mut bytes_returned: u32 = 0;
        unsafe {
            let _ = WSAIoctl(
                socket.as_raw_socket() as usize,
                SIO_UDP_CONNRESET,
                &enable as *const u32 as *const std::ffi::c_void,
                std::mem::size_of::<u32>() as u32,
                std::ptr::null_mut(),
                0,
                &mut bytes_returned,
                std::ptr::null_mut(),
                std::ptr::null(),
            );
        }
    }
    #[cfg(not(windows))]
    {
        let _ = socket;
    }
}

/// Preallocates contiguous NTFS clusters via `FileAllocationInfo` (class 5) while keeping `EOF = VDL = 0`,
/// preventing fragmentation and synchronous NTFS zero-fill pauses on sequential writes.
pub fn preallocate_file_clusters(file: &std::fs::File, size: u64) -> std::io::Result<()> {
    if size == 0 {
        return Ok(());
    }
    #[cfg(windows)]
    {
        use std::os::windows::io::AsRawHandle;
        const FILE_ALLOCATION_INFO_CLASS: i32 = 5;
        let alloc_bytes = i64::try_from(size)
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidInput, "size overflow"))?;
        let ok = unsafe {
            SetFileInformationByHandle(
                file.as_raw_handle() as isize,
                FILE_ALLOCATION_INFO_CLASS,
                &alloc_bytes as *const i64 as *const std::ffi::c_void,
                std::mem::size_of::<i64>() as u32,
            )
        };
        if ok == 0 {
            return Err(std::io::Error::last_os_error());
        }
        Ok(())
    }
    #[cfg(not(windows))]
    {
        let _ = (file, size);
        Ok(())
    }
}

/// Applies modification timestamp directly onto an already-open `File` handle without reopening it.
pub fn apply_mtime_on_handle(file: &std::fs::File, mtime_secs: i64) {
    if mtime_secs > 0
        && let Some(ts) = std::time::UNIX_EPOCH.checked_add(std::time::Duration::from_secs(mtime_secs as u64))
    {
        let _ = file.set_modified(ts);
    }
}

/// Retries a final file rename with exponential backoff to handle transient Windows Defender
/// or Explorer file locks (`ERROR_SHARING_VIOLATION` / `os error 32`).
pub fn rename_with_retry(from: &Path, to: &Path) -> std::io::Result<()> {
    let from_ext = to_extended_path(from);
    let to_ext = to_extended_path(to);
    let delays_ms = [50, 100, 250, 500, 1000, 1500];
    let mut last_err = None;
    for (idx, delay) in std::iter::once(&0).chain(delays_ms.iter()).enumerate() {
        if idx > 0 {
            std::thread::sleep(std::time::Duration::from_millis(*delay));
        }
        match std::fs::rename(&from_ext, &to_ext) {
            Ok(()) => return Ok(()),
            Err(e) => {
                // Retry on sharing violation (32) or access denied (5) transient AV locks
                if matches!(e.raw_os_error(), Some(32) | Some(5)) {
                    last_err = Some(e);
                    continue;
                }
                return Err(e);
            }
        }
    }
    Err(last_err.unwrap_or_else(|| std::io::Error::other("rename failed after retries")))
}

/// Opens a source file with `FILE_FLAG_SEQUENTIAL_SCAN` on Windows for OS prefetching.
pub fn open_sequential_read(path: &Path) -> std::io::Result<std::fs::File> {
    let ext = to_extended_path(path);
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        const FILE_FLAG_SEQUENTIAL_SCAN: u32 = 0x0800_0000;
        std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(FILE_FLAG_SEQUENTIAL_SCAN)
            .open(ext)
    }
    #[cfg(not(windows))]
    {
        std::fs::File::open(ext)
    }
}

/// Returns `(available_bytes, is_fat32)` for `dest_dir`, creating it if missing.
pub fn disk_status(dest_dir: &Path) -> std::io::Result<(u64, bool)> {
    let ext_dir = to_extended_path(dest_dir);
    std::fs::create_dir_all(&ext_dir)?;
    let available = fs2::available_space(&ext_dir).or_else(|_| fs2::available_space(dest_dir))?;
    #[cfg(windows)]
    let fat32 = is_fat32(dest_dir);
    #[cfg(not(windows))]
    let fat32 = false;
    Ok((available, fat32))
}

/// Checks if a destination filesystem is FAT32 (4 GiB - 1 byte max file size).
/// Returns an error early if `size > 4_294_967_295` on a FAT32 volume.
pub fn check_disk_limits(dest_dir: &Path, total_needed: u64, max_single_file: u64) -> crate::error::Result<()> {
    let (available, fat32) = disk_status(dest_dir)?;
    if available < total_needed {
        return Err(crate::error::LanBeamError::InsufficientSpace {
            needed: total_needed,
            available,
        });
    }
    if max_single_file > 4_294_967_295 && fat32 {
        return Err(crate::error::LanBeamError::Fat32LimitExceeded {
            path: dest_dir.display().to_string(),
            size: max_single_file,
        });
    }
    Ok(())
}

#[cfg(windows)]
fn is_fat32(path: &Path) -> bool {
    use std::os::windows::ffi::OsStrExt;
    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn GetVolumeInformationW(
            lpRootPathName: *const u16,
            lpVolumeNameBuffer: *mut u16,
            nVolumeNameSize: u32,
            lpVolumeSerialNumber: *mut u32,
            lpMaximumComponentLength: *mut u32,
            lpFileSystemFlags: *mut u32,
            lpFileSystemNameBuffer: *mut u16,
            nFileSystemNameSize: u32,
        ) -> i32;
    }
    let abs = std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
    let s = abs.to_string_lossy();
    let trimmed = s.strip_prefix(r"\\?\").unwrap_or(&s);
    let root = if trimmed.len() >= 3 && trimmed.as_bytes()[1] == b':' {
        format!("{}\\", &trimmed[..2])
    } else {
        return false;
    };
    let wide_root: Vec<u16> = std::ffi::OsStr::new(&root)
        .encode_wide()
        .chain(std::iter::once(0))
        .collect();
    let mut fs_name = [0u16; 32];
    let ok = unsafe {
        GetVolumeInformationW(
            wide_root.as_ptr(),
            std::ptr::null_mut(),
            0,
            std::ptr::null_mut(),
            std::ptr::null_mut(),
            std::ptr::null_mut(),
            fs_name.as_mut_ptr(),
            fs_name.len() as u32,
        )
    };
    if ok == 0 {
        return false;
    }
    let len = fs_name.iter().position(|&c| c == 0).unwrap_or(fs_name.len());
    let name = String::from_utf16_lossy(&fs_name[..len]);
    name.eq_ignore_ascii_case("FAT32")
}

#[derive(serde::Serialize, serde::Deserialize)]
struct PersistedConfig {
    out_dir: String,
}

fn config_file_path() -> Option<PathBuf> {
    #[cfg(windows)]
    {
        std::env::var_os("LOCALAPPDATA").map(|d| PathBuf::from(d).join("LANBeam").join("config.json"))
    }
    #[cfg(not(windows))]
    {
        std::env::var_os("HOME").map(|d| PathBuf::from(d).join(".config").join("lanbeam").join("config.json"))
    }
}

/// Loads the user-chosen Web UI destination folder from local app config if present.
pub fn load_saved_out_dir() -> Option<PathBuf> {
    let path = config_file_path()?;
    let raw = std::fs::read_to_string(path).ok()?;
    let cfg: PersistedConfig = serde_json::from_str(&raw).ok()?;
    let dir = PathBuf::from(cfg.out_dir);
    if dir.as_os_str().is_empty() {
        None
    } else {
        Some(dir)
    }
}

/// Persists the chosen Web UI destination folder to local app config.
pub fn save_saved_out_dir(dir: &Path) -> std::io::Result<()> {
    let Some(path) = config_file_path() else {
        return Ok(());
    };
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let body = serde_json::to_string_pretty(&PersistedConfig {
        out_dir: dir.to_string_lossy().to_string(),
    })
    .map_err(std::io::Error::other)?;
    std::fs::write(path, body)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extended_path_normalizes_dot_and_parent_segments() {
        let p = to_extended_path(Path::new("./lanbeam-received/sub/../file.txt"));
        let s = p.to_string_lossy();
        #[cfg(windows)]
        {
            assert!(!s.contains("/"));
            assert!(!s.contains(r"\.\"));
            assert!(!s.contains(r"\..\"));
            assert!(s.ends_with(r"lanbeam-received\file.txt"));
        }
        #[cfg(not(windows))]
        {
            assert_eq!(s, "./lanbeam-received/sub/../file.txt");
        }
    }
}
