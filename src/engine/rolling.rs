//! Rolling checkpoint lifecycle. One persistent in-flight checkpoint per volume.
use crate::{Result, State, Volume, error};
use std::{
    fs::{self, File},
    path::Path,
};
const PIN: &str = "internal-rolling.json";
impl Volume {
    fn transfer_state(&self) -> Result<Option<State>> {
        let p = self.root.join("pins").join(PIN);
        if !p.exists() {
            return Ok(None);
        }
        if !fs::symlink_metadata(&p)?.is_file() {
            return Err(error("invalid transfer pin"));
        }
        let state: State = serde_json::from_slice(&fs::read(p)?)?;
        let current = self.state()?;
        if state.volume_id != current.volume_id
            || state.writer_epoch != current.writer_epoch
            || state.active.is_some()
        {
            return Err(error("transfer identity/epoch mismatch"));
        }
        for layer in &state.layers {
            // Published immutable layers are already verified. A pin referencing
            // any other layer must still prove its checksum before being reused.
            let published = current
                .layers
                .iter()
                .any(|known| known.name == layer.name && known.sha256 == layer.sha256);
            if !crate::valid_name(&layer.name)
                || !fs::symlink_metadata(self.root.join(&layer.name))?.is_file()
                || (!published && crate::hash(&self.root.join(&layer.name))? != layer.sha256)
            {
                return Err(error("transfer checkpoint corrupted"));
            }
        }
        Ok(Some(state))
    }
    /// Coalesce repeated requests. Only the first request seals a new active layer.
    pub async fn rolling_begin(&self, max_files: usize) -> Result<State> {
        self.ensure_mutable()?;
        if !(5..=64).contains(&max_files) {
            return Err(error(
                "max-files must be 5..=64, including compaction temporary layers",
            ));
        }
        if let Some(state) = self.transfer_state()? {
            return Ok(state);
        }
        // history/ contains only engine-created internal recovery roots. Explicit user pins survive.
        self.expire_history()?;
        self.gc(true)?;
        let mut count = 0;
        for entry in fs::read_dir(&self.root)? {
            let entry = entry?;
            if entry.file_name().to_str().is_some_and(crate::valid_name) {
                count += 1;
            }
        }
        // Reserve two files for compaction and one for sealing; do not delete pinned data to make room.
        if count + 3 > max_files {
            return Err(error(
                "mirror file budget exhausted by retained references; writes may continue",
            ));
        }
        let before = self.state()?;
        let compact = before.layers.len() >= 2 && count + 4 > max_files;
        let next = if !before.layers.is_empty() && self.active_is_clean()? {
            before.clone()
        } else if compact {
            self.prepare_compact().await?
        } else {
            self.prepare_snapshot()?
        };
        self.commit_rolling(before, next)
    }
    // Prepared new layers have just been hashed by snapshot/compact (or the
    // online delta copy); unchanged layers are from the published state.
    pub(crate) fn commit_rolling(&self, before: State, next: State) -> Result<State> {
        let mut checkpoint = next.clone();
        checkpoint.active = None;
        let intent = RollingIntent {
            before,
            next,
            pin: checkpoint.clone(),
        };
        crate::durable::replace(
            &self.root.join("rolling.intent.json"),
            &serde_json::to_vec(&intent)?,
        )?;
        recover_with(&self.root, false)?;
        self.expire_history()?;
        self.gc(true)?;
        Ok(checkpoint)
    }
    pub(crate) fn rolling_needs_compact(&self, max_files: usize) -> Result<bool> {
        if self.root.join("pins/internal-rolling.json").exists() {
            return Ok(false);
        }
        self.expire_history()?;
        self.gc(true)?;
        let mut count = 0;
        for entry in fs::read_dir(&self.root)? {
            if entry?.file_name().to_str().is_some_and(crate::valid_name) {
                count += 1;
            }
        }
        if count + 3 > max_files {
            return Err(error("mirror file budget exhausted"));
        }
        Ok(self.state()?.layers.len() >= 2 && count + 4 > max_files && !self.active_is_clean()?)
    }
    /// Publish only the pinned checkpoint, never whatever newer state happens to exist.
    /// Receiver save+fsync must succeed before sender releases its persistent reference.
    pub fn rolling_sync_to(&self, dst: &Path, fault_after: Option<u64>) -> Result<u64> {
        let checkpoint = self
            .transfer_state()?
            .ok_or_else(|| error("no in-flight checkpoint; run rolling-begin"))?;
        let bytes = self.sync_state_to(checkpoint.clone(), dst, fault_after, true)?;
        // A post-copy read verifies publication, identity and exact manifest before acknowledging.
        let received = Volume::open(dst)?;
        let state = received.state()?;
        if state.volume_id != checkpoint.volume_id
            || state.writer_epoch != checkpoint.writer_epoch
            || state.checkpoint_seq != checkpoint.checkpoint_seq
            || serde_json::to_vec(&state.layers)? != serde_json::to_vec(&checkpoint.layers)?
        {
            return Err(error(
                "receiver did not publish the expected recovery point",
            ));
        }
        self.rolling_ack(&checkpoint)?;
        // Publication/ack already succeeded: cleanup failure must not be reported as transfer loss.
        if let Err(e) = received.expire_history().and_then(|_| received.gc(true)) {
            eprintln!("receiver cleanup deferred after successful publication: {e}");
        }
        Ok(bytes)
    }
    /// Called only after a durable receiver acknowledgement of the exact pinned manifest.
    pub fn rolling_ack(&self, checkpoint: &State) -> Result<()> {
        self.ensure_mutable()?;
        let Some(pinned) = self.transfer_state()? else {
            let path = self.root.join("rolling-ack.json");
            if path.exists()
                && serde_json::to_vec(&serde_json::from_slice::<State>(&fs::read(path)?)?)?
                    == serde_json::to_vec(checkpoint)?
            {
                return Ok(());
            }
            return Err(error("no matching transfer pin or acknowledgement"));
        };
        if serde_json::to_vec(&pinned)? != serde_json::to_vec(checkpoint)? {
            return Err(error("acknowledgement does not match transfer pin"));
        }
        crate::durable::replace(
            &self.root.join("rolling-ack.json"),
            &serde_json::to_vec_pretty(checkpoint)?,
        )?;
        crate::durable::boundary("ack:recorded");
        fs::remove_file(self.root.join("pins").join(PIN))?;
        crate::durable::boundary("ack:removed");
        File::open(self.root.join("pins"))?.sync_all()?;
        Ok(())
    }
}

#[derive(serde::Serialize, serde::Deserialize)]
struct RollingIntent {
    before: State,
    next: State,
    pin: State,
}
pub(crate) fn recover(root: &Path) -> Result<()> {
    recover_with(root, true)
}
fn recover_with(root: &Path, checksums: bool) -> Result<()> {
    let path = root.join("rolling.intent.json");
    if !path.exists() {
        return Ok(());
    }
    if !fs::symlink_metadata(&path)?.is_file() {
        return Err(error("invalid rolling intent"));
    }
    let intent: RollingIntent = serde_json::from_slice(&fs::read(&path)?)?;
    let current: State = serde_json::from_slice(&fs::read(root.join("state.json"))?)?;
    let same = |a: &State, b: &State| -> Result<bool> {
        Ok(serde_json::to_vec(a)? == serde_json::to_vec(b)?)
    };
    let mut expected = intent.next.clone();
    expected.active = None;
    if !same(&expected, &intent.pin)? {
        return Err(error("rolling pin does not match prepared state"));
    }
    // A clean overlay re-pins exactly the already published state. In that
    // case only the transfer pin needs a durable write, not state.json.
    if !same(&current, &intent.next)? {
        if !same(&current, &intent.before)? {
            return Err(error("rolling intent conflicts with current state"));
        }
        if checksums {
            crate::durable::publish(root, &intent.next)?;
        } else {
            crate::durable::publish_preverified(root, &intent.next)?;
        }
    }
    if checksums {
        crate::durable::validate(root, &intent.next)?;
    } else {
        crate::durable::validate_preverified(root, &intent.next)?;
    }
    crate::durable::boundary("rolling:state");
    let pins = root.join("pins");
    if let Ok(meta) = fs::symlink_metadata(&pins)
        && !meta.is_dir()
    {
        return Err(error("invalid pins directory"));
    }
    fs::create_dir_all(&pins)?;
    crate::durable::replace(&pins.join(PIN), &serde_json::to_vec_pretty(&intent.pin)?)?;
    crate::durable::boundary("rolling:pin");
    fs::remove_file(path)?;
    File::open(root)?.sync_all()?;
    Ok(())
}

#[cfg(test)]
mod crash_tests {
    use super::*;
    #[test]
    fn child() {
        let Ok(root) = std::env::var("LOCALREPLICA_ROLLING_ROOT") else {
            return;
        };
        let v = Volume::open(Path::new(&root)).unwrap();
        if std::env::var("LOCALREPLICA_ROLLING_ACK").is_ok() {
            let state = v.transfer_state().unwrap().unwrap();
            v.rolling_ack(&state).unwrap();
        } else {
            tokio::runtime::Builder::new_current_thread()
                .build()
                .unwrap()
                .block_on(v.rolling_begin(8))
                .unwrap();
        }
    }
    #[test]
    fn seal_and_ack_crashes_preserve_exact_pin_and_reject_late_ack() -> Result<()> {
        let points = [
            "rolling.intent.json:file",
            "rolling.intent.json:rename",
            "rolling.intent.json:directory",
            "rolling:state",
            "internal-rolling.json:file",
            "internal-rolling.json:rename",
            "internal-rolling.json:directory",
            "rolling:pin",
            "rolling-ack.json:file",
            "rolling-ack.json:rename",
            "rolling-ack.json:directory",
            "ack:recorded",
            "ack:removed",
        ];
        for point in points {
            let t = tempfile::tempdir()?;
            let root = t.path().join("v");
            let rt = tokio::runtime::Builder::new_current_thread().build()?;
            let v = Volume::init(&root, 8 << 20)?;
            rt.block_on(v.write(0, &[31; 512]))?;
            let ack = point.starts_with("ack:") || point.starts_with("rolling-ack");
            if ack {
                rt.block_on(v.rolling_begin(8))?;
            }
            drop(v);
            let mut command = std::process::Command::new(std::env::current_exe()?);
            command
                .args(["--exact", "engine::rolling::crash_tests::child"])
                .env("LOCALREPLICA_ROLLING_ROOT", &root)
                .env("LOCALREPLICA_TEST_CRASH", point);
            if ack {
                command.env("LOCALREPLICA_ROLLING_ACK", "1");
            }
            assert_eq!(command.output()?.status.code(), Some(93), "{point}");
            let v = Volume::open(&root)?;
            assert_eq!(rt.block_on(v.read(0, 512))?, vec![31; 512]);
            let checkpoint = if ack {
                let s = match v.transfer_state()? {
                    Some(s) => s,
                    None => serde_json::from_slice(&fs::read(root.join("rolling-ack.json"))?)?,
                };
                v.rolling_ack(&s)?;
                v.rolling_ack(&s)?;
                s
            } else {
                let s = rt.block_on(v.rolling_begin(8))?;
                assert_eq!(
                    rt.block_on(v.rolling_begin(8))?.checkpoint_seq,
                    s.checkpoint_seq
                );
                v.gc(true)?;
                v.rolling_ack(&s)?;
                s
            };
            rt.block_on(v.write(512, &[32; 512]))?;
            let newer = rt.block_on(v.rolling_begin(8))?;
            assert!(newer.checkpoint_seq > checkpoint.checkpoint_seq);
            assert!(v.rolling_ack(&checkpoint).is_err(), "late ack: {point}");
            assert!(root.join("pins/internal-rolling.json").exists());
            v.gc(true)?;
        }
        Ok(())
    }
}
