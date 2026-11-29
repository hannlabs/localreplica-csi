//! Conservative mark-and-sweep. Fail closed on missing/corrupt manifests or dependencies.
use crate::{Result, State, Volume, error, valid_name};
use qcow2_rs::meta::Qcow2Header;
use std::{
    collections::BTreeSet,
    fs::{self, File},
    io::Read,
    path::Path,
};
#[derive(serde::Serialize, Debug)]
pub struct GcReport {
    pub keep: Vec<String>,
    pub remove: Vec<String>,
    pub bytes: u64,
    pub applied: bool,
}
fn walk(
    root: &Path,
    name: &str,
    marked: &mut BTreeSet<String>,
    stack: &mut BTreeSet<String>,
) -> Result<()> {
    if !valid_name(name) {
        return Err(error("invalid layer reference"));
    }
    if stack.contains(name) {
        return Err(error("cyclic backing chain"));
    }
    if marked.contains(name) {
        return Ok(());
    }
    if stack.len() > 64 {
        return Err(error("backing chain too deep"));
    }
    let path = root.join(name);
    let meta = fs::symlink_metadata(&path)?;
    if !meta.is_file() || meta.file_type().is_symlink() {
        return Err(error("layer must be a regular file"));
    }
    let mut header = vec![0; 65536];
    let n = File::open(path)?.read(&mut header)?;
    let parsed = Qcow2Header::from_buf(&header[..n])?;
    stack.insert(name.to_owned());
    if let Some(parent) = parsed.backing_filename() {
        walk(root, parent, marked, stack)?;
    }
    stack.remove(name);
    marked.insert(name.to_owned());
    Ok(())
}
// Only unpublished files produced by our atomic manifest replacement are
// disposable. Unknown names, symlinks and directories remain hard errors.
pub(crate) fn cleanup_manifest_temps(root: &Path) -> Result<()> {
    for dirname in ["history", "pins"] {
        let dir = root.join(dirname);
        let meta = match fs::symlink_metadata(&dir) {
            Ok(m) => m,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => return Err(e.into()),
        };
        if !meta.is_dir() {
            return Err(error("invalid manifest directory"));
        }
        let mut pending = Vec::new();
        for entry in fs::read_dir(&dir)? {
            let entry = entry?;
            let name = entry.file_name();
            let name = name
                .to_str()
                .ok_or_else(|| error("invalid manifest filename"))?;
            let Some(base) = name.strip_suffix(".json.tmp") else {
                continue;
            };
            let generated = if dirname == "history" {
                base.strip_prefix("layer-")
                    .and_then(|v| v.strip_suffix(".qcow2"))
                    .is_some_and(|v| !v.is_empty() && v.bytes().all(|b| b.is_ascii_digit()))
            } else {
                base == "internal-rolling"
                    || (!base.starts_with("internal-")
                        && !base.is_empty()
                        && base.len() <= 64
                        && base.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-'))
            };
            if !generated || !entry.file_type()?.is_file() {
                return Err(error("unexpected manifest temporary entry"));
            }
            // A published .json remains the only reference. Its temporary
            // replacement is not an acknowledged pin or history point.
            pending.push(entry.path());
        }
        for path in &pending {
            fs::remove_file(path)?;
        }
        if !pending.is_empty() {
            File::open(&dir)?.sync_all()?;
        }
    }
    Ok(())
}
impl Volume {
    pub fn gc(&self, apply: bool) -> Result<GcReport> {
        let mut metric = crate::metrics::Operation::new("gc");
        self.ensure_mutable()?;
        cleanup_manifest_temps(&self.root)?;
        let mut states = vec![self.state()?];
        // All retained history and explicit transfer/snapshot pins are roots.
        for dirname in ["history", "pins"] {
            let path = self.root.join(dirname);
            if !path.exists() {
                continue;
            }
            if fs::symlink_metadata(&path)?.file_type().is_symlink() {
                return Err(error("manifest directory is a symlink"));
            }
            for entry in fs::read_dir(path)? {
                let e = entry?;
                if !e.file_type()?.is_file()
                    || e.path().extension().and_then(|s| s.to_str()) != Some("json")
                {
                    return Err(error("unexpected manifest entry; refusing GC"));
                }
                let state: State = serde_json::from_slice(&fs::read(e.path())?)?;
                if state.volume_id != states[0].volume_id {
                    return Err(error("manifest belongs to another volume"));
                }
                states.push(state);
            }
        }
        let mut keep = BTreeSet::new();
        for state in states {
            for n in state
                .layers
                .iter()
                .map(|l| l.name.as_str())
                .chain(state.active.as_deref())
            {
                walk(&self.root, n, &mut keep, &mut BTreeSet::new())?;
            }
        }
        let mut remove = vec![];
        let mut bytes = 0;
        for e in fs::read_dir(&self.root)? {
            let e = e?;
            let n = e
                .file_name()
                .into_string()
                .map_err(|_| error("invalid filename"))?;
            if valid_name(&n) && !keep.contains(&n) {
                if !e.file_type()?.is_file() {
                    return Err(error("non-regular unreferenced layer"));
                }
                bytes += e.metadata()?.len();
                remove.push(n);
            }
        }
        remove.sort();
        if apply {
            for n in &remove {
                fs::remove_file(self.root.join(n))?;
            }
            File::open(&self.root)?.sync_all()?;
        }
        metric.finish(true);
        if apply {
            crate::metrics::increment("localreplica_gc_reclaimed_bytes_total", bytes);
        }
        Ok(GcReport {
            keep: keep.into_iter().collect(),
            remove,
            bytes,
            applied: apply,
        })
    }
    /// Explicit acknowledgement that all archived internal recovery points can be forgotten.
    /// Snapshot/transfer pins remain protected. Actual image deletion is a separate GC pass.
    pub fn expire_history(&self) -> Result<usize> {
        self.ensure_mutable()?;
        cleanup_manifest_temps(&self.root)?;
        let path = self.root.join("history");
        if !path.exists() {
            return Ok(0);
        }
        if fs::symlink_metadata(&path)?.file_type().is_symlink() {
            return Err(error("history symlink"));
        }
        let mut files = vec![];
        for e in fs::read_dir(&path)? {
            let e = e?;
            if !e.file_type()?.is_file()
                || e.path().extension().and_then(|s| s.to_str()) != Some("json")
            {
                return Err(error("unexpected history entry"));
            }
            files.push(e.path());
        }
        for p in &files {
            fs::remove_file(p)?;
        }
        File::open(path)?.sync_all()?;
        Ok(files.len())
    }
    pub fn pin(&self, id: &str) -> Result<()> {
        self.ensure_mutable()?;
        if id.starts_with("internal-")
            || id.is_empty()
            || id.len() > 64
            || !id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
        {
            return Err(error("invalid pin id"));
        }
        let mut state = self.state()?;
        state.active = None;
        if state.layers.is_empty() {
            return Err(error("no checkpoint to pin"));
        }
        let pins = self.root.join("pins");
        if pins.exists() && fs::symlink_metadata(&pins)?.file_type().is_symlink() {
            return Err(error("pins directory is a symlink"));
        }
        fs::create_dir_all(&pins)?;
        let path = pins.join(format!("{id}.json"));
        let data = serde_json::to_vec_pretty(&state)?;
        if path.exists() {
            if fs::read(path)? == data {
                return Ok(());
            }
            return Err(error("pin id already refers to another checkpoint"));
        }
        crate::durable::replace(&path, &data)?;
        Ok(())
    }
}
