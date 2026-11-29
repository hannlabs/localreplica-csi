//! Local control socket; only the exporter mutates a mounted volume.
use crate::{Result, error};
use std::{
    fs,
    io::{Read, Write},
    os::unix::{
        fs::{FileTypeExt, PermissionsExt},
        net::{UnixListener, UnixStream},
    },
    path::{Path, PathBuf},
    time::Duration,
};
pub(crate) struct Listener {
    pub socket: UnixListener,
    path: PathBuf,
}
impl Listener {
    pub fn bind(root: &Path) -> Result<Self> {
        let path = root.join("control.sock");
        // Caller holds the volume lock, so a stale socket cannot belong to a live exporter.
        if let Ok(m) = fs::symlink_metadata(&path) {
            if !m.file_type().is_socket() {
                return Err(error("control.sock exists and is not a socket"));
            }
            fs::remove_file(&path)?;
        }
        let socket = UnixListener::bind(&path)?;
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600))?;
        Ok(Self { socket, path })
    }
}
impl Drop for Listener {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.path);
    }
}
pub fn snapshot(root: &Path) -> Result<serde_json::Value> {
    request(root, b'S')
}
pub fn rolling_begin(root: &Path) -> Result<serde_json::Value> {
    request(root, b'B')
}
pub fn compact(root: &Path) -> Result<serde_json::Value> {
    request(root, b'C')
}
fn request(root: &Path, command: u8) -> Result<serde_json::Value> {
    let mut s = UnixStream::connect(root.join("control.sock"))?;
    s.set_read_timeout(Some(Duration::from_secs(300)))?;
    s.set_write_timeout(Some(Duration::from_secs(5)))?;
    s.write_all(&[command])?;
    let mut data = vec![];
    s.take(65536).read_to_end(&mut data)?;
    let reply: serde_json::Value = serde_json::from_slice(&data)?;
    if reply.get("error").is_some() {
        return Err(error(reply["error"].as_str().unwrap_or("snapshot failed")));
    }
    Ok(reply)
}

/// Submit the exact receiver manifest to the exporter, which owns the volume lock.
pub fn rolling_ack(root: &Path, checkpoint: &crate::State) -> Result<()> {
    let mut s = UnixStream::connect(root.join("control.sock"))?;
    s.set_read_timeout(Some(Duration::from_secs(5)))?;
    s.set_write_timeout(Some(Duration::from_secs(5)))?;
    let b = serde_json::to_vec(checkpoint)?;
    if b.len() > 65536 {
        return Err(error("ack too large"));
    }
    s.write_all(b"A")?;
    s.write_all(&(b.len() as u32).to_be_bytes())?;
    s.write_all(&b)?;
    let mut b = Vec::new();
    s.take(65536).read_to_end(&mut b)?;
    let reply: serde_json::Value = serde_json::from_slice(&b)?;
    if reply.get("error").is_some() {
        return Err(error("exporter rejected acknowledgement"));
    }
    Ok(())
}
