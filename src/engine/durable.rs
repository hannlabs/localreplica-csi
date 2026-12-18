//! Local file commit protocol. Kubernetes owns desired state; this journal only
//! protects the relationship between durable images and published local state.
use crate::{Result, State, error};
use serde::{Deserialize, Serialize};
use std::{
    fs::{self, File, OpenOptions},
    io::Write,
    path::Path,
};
#[derive(Serialize, Deserialize)]
struct Commit {
    version: u32,
    before: Option<Vec<u8>>,
    after: State,
}
pub(crate) fn boundary(_name: &str) {
    #[cfg(test)]
    if std::env::var("LOCALREPLICA_TEST_CRASH").as_deref() == Ok(_name) {
        std::process::exit(93);
    }
}
pub(crate) fn replace(path: &Path, bytes: &[u8]) -> Result<()> {
    let parent = path
        .parent()
        .ok_or_else(|| error("missing commit parent"))?;
    let name = path
        .file_name()
        .and_then(|s| s.to_str())
        .ok_or_else(|| error("invalid commit filename"))?;
    let tmp = parent.join(format!("{name}.tmp"));
    for p in [path, &tmp] {
        if let Ok(m) = fs::symlink_metadata(p)
            && !m.is_file()
        {
            return Err(error("commit target is not a regular file"));
        }
    }
    let mut f = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(&tmp)?;
    f.write_all(bytes)?;
    f.sync_all()?;
    boundary(&format!("{name}:file"));
    fs::rename(&tmp, path)?;
    boundary(&format!("{name}:rename"));
    File::open(parent)?.sync_all()?;
    boundary(&format!("{name}:directory"));
    Ok(())
}
pub(crate) fn validate(root: &Path, state: &State) -> Result<()> {
    validate_with(root, state, true)
}
// Only same-operation callers that have verified all new layers and hold the
// volume lock may reuse their checksums. Recovery never trusts this shortcut.
pub(crate) fn validate_preverified(root: &Path, state: &State) -> Result<()> {
    validate_with(root, state, false)
}
fn validate_with(root: &Path, state: &State, checksums: bool) -> Result<()> {
    crate::capacity::validate(state.size)?;
    if state.volume_id.is_empty() || state.layers.len() > 63 {
        return Err(error("invalid commit identity or chain"));
    }
    for layer in &state.layers {
        if !crate::valid_name(&layer.name)
            || !fs::symlink_metadata(root.join(&layer.name))?.is_file()
            || (checksums && crate::hash(&root.join(&layer.name))? != layer.sha256)
        {
            return Err(error("unverified commit checkpoint"));
        }
    }
    if let Some(active) = &state.active
        && (!crate::valid_name(active) || !fs::symlink_metadata(root.join(active))?.is_file())
    {
        return Err(error("commit active image missing"));
    }
    let mut names = std::collections::HashSet::new();
    let mut parent: Option<&str> = None;
    for name in state
        .layers
        .iter()
        .map(|l| l.name.as_str())
        .chain(state.active.as_deref())
    {
        if !names.insert(name) {
            return Err(error("duplicate image in committed layout"));
        }
        let path = root.join(name);
        let mut image = File::open(&path)?;
        use std::io::Read;
        let mut header = vec![0; 65536];
        let len = image.read(&mut header)?;
        let parsed = qcow2_rs::meta::Qcow2Header::from_buf(&header[..len])?;
        if parsed.backing_filename().map(String::as_str) != parent {
            return Err(error("committed backing chain mismatch"));
        }
        if len < 32 || u64::from_be_bytes(header[24..32].try_into()?) != state.size {
            return Err(error("committed image capacity mismatch"));
        }
        if checksums {
            image.sync_all()?;
        }
        parent = Some(name);
    }
    Ok(())
}
pub(crate) fn recover(root: &Path) -> Result<()> {
    recover_with(root, true)
}
fn recover_with(root: &Path, checksums: bool) -> Result<()> {
    let path = root.join("state.commit.json");
    if !path.exists() {
        return Ok(());
    }
    if !fs::symlink_metadata(&path)?.is_file() {
        return Err(error("invalid state commit journal"));
    }
    let commit: Commit = serde_json::from_slice(&fs::read(&path)?)?;
    if commit.version != 1 {
        return Err(error("unknown state commit journal version"));
    }
    let current = match fs::read(root.join("state.json")) {
        Ok(b) => Some(b),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
        Err(e) => return Err(e.into()),
    };
    let after = serde_json::to_vec_pretty(&commit.after)?;
    if current.as_deref() != Some(after.as_slice()) && current != commit.before {
        return Err(error("state changed outside pending transaction"));
    }
    validate_with(root, &commit.after, checksums)?;
    replace(&root.join("state.json"), &after)?;
    fs::remove_file(path)?;
    File::open(root)?.sync_all()?;
    boundary("state:complete");
    Ok(())
}
pub(crate) fn publish(root: &Path, state: &State) -> Result<()> {
    publish_with(root, state, true)
}
/// Caller holds the exclusive lock and has verified new immutable layers in this
/// operation; unchanged layers derive from the previously published manifest.
/// No proof is persisted: crash recovery always revalidates image checksums.
pub(crate) fn publish_preverified(root: &Path, state: &State) -> Result<()> {
    publish_with(root, state, false)
}
fn publish_with(root: &Path, state: &State, checksums: bool) -> Result<()> {
    if root.join("state.commit.json").exists() {
        return Err(error("pending commit must be recovered before mutation"));
    }
    // All referenced image files and directory entries must precede journal publication.
    validate_with(root, state, checksums)?;
    File::open(root)?.sync_all()?;
    boundary("state:images");
    let before = match fs::read(root.join("state.json")) {
        Ok(b) => Some(b),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
        Err(e) => return Err(e.into()),
    };
    let commit = Commit {
        version: 1,
        before,
        after: state.clone(),
    };
    replace(
        &root.join("state.commit.json"),
        &serde_json::to_vec(&commit)?,
    )?;
    recover_with(root, checksums)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn crash_child() {
        let Ok(root) = std::env::var("LOCALREPLICA_TEST_ROOT") else {
            return;
        };
        let v = crate::Volume::open(Path::new(&root)).unwrap();
        if std::env::var("LOCALREPLICA_TEST_OPERATION").as_deref() == Ok("compact") {
            tokio::runtime::Builder::new_current_thread()
                .build()
                .unwrap()
                .block_on(v.compact())
                .unwrap();
        } else {
            v.snapshot().unwrap();
        }
    }
    #[test]
    fn every_state_commit_boundary_reopens_to_one_valid_layout() -> Result<()> {
        for operation in ["snapshot", "compact"] {
            for point in [
                "state:images",
                "state.commit.json:file",
                "state.commit.json:rename",
                "state.commit.json:directory",
                "state.json:file",
                "state.json:rename",
                "state.json:directory",
                "state:complete",
            ] {
                let t = tempfile::tempdir()?;
                let root = t.path().join("volume");
                let v = crate::Volume::init(&root, 8 << 20)?;
                let runtime = tokio::runtime::Builder::new_current_thread().build()?;
                runtime.block_on(v.write(0, &[29; 512]))?;
                drop(v);
                let child = std::process::Command::new(std::env::current_exe()?)
                    .args([
                        "--exact",
                        "engine::durable::tests::crash_child",
                        "--nocapture",
                    ])
                    .env("LOCALREPLICA_TEST_ROOT", &root)
                    .env("LOCALREPLICA_TEST_OPERATION", operation)
                    .env("LOCALREPLICA_TEST_CRASH", point)
                    .output()?;
                assert_eq!(
                    child.status.code(),
                    Some(93),
                    "{point}: {}",
                    String::from_utf8_lossy(&child.stderr)
                );
                let v = crate::Volume::open(&root)?;
                assert_eq!(runtime.block_on(v.read(0, 512))?, vec![29; 512], "{point}");
                let state = v.state()?;
                assert!(state.checkpoint_seq <= 1);
                v.gc(true)?;
                assert_eq!(runtime.block_on(v.read(0, 512))?, vec![29; 512]);
                assert!(!root.join("state.commit.json").exists());
                drop(v);
                crate::Volume::open(&root)?;
            }
        }
        Ok(())
    }
    #[test]
    fn corrupted_or_conflicting_intent_refuses_mutation() -> Result<()> {
        let t = tempfile::tempdir()?;
        let root = t.path().join("v");
        let v = crate::Volume::init(&root, 8 << 20)?;
        drop(v);
        fs::write(root.join("state.commit.json"), b"{")?;
        assert!(crate::Volume::open(&root).is_err());
        Ok(())
    }
}
