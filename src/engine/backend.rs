//! Exclusive backend owner. All paths release failed caches without flushing.
use crate::{Result, error, file_io::FileIo};
use qcow2_rs::dev::Qcow2Dev;
use std::{
    cell::Cell,
    fs::File,
    path::{Path, PathBuf},
};
pub(crate) struct BlockBackend {
    device: Option<Qcow2Dev<FileIo>>,
    failed: Cell<bool>,
    path: PathBuf,
}
impl BlockBackend {
    pub fn open(path: &Path, ro: bool, depth: usize) -> Result<Self> {
        Ok(Self {
            device: Some(crate::open_qcow(path, ro, depth)?),
            failed: Cell::new(false),
            path: path.into(),
        })
    }
    fn device(&self) -> Result<&Qcow2Dev<FileIo>> {
        if self.failed.get() {
            return Err(error("backend instance failed; reuse forbidden"));
        }
        self.device.as_ref().ok_or_else(|| error("backend closed"))
    }
    fn checked<T>(&self, result: Result<T>) -> Result<T> {
        if result.is_err() {
            self.failed.set(true);
        }
        result
    }
    pub async fn qcow2_prep_io(&self) -> Result<()> {
        self.checked(self.device()?.qcow2_prep_io().await.map_err(Into::into))
    }
    pub async fn read_at(&self, data: &mut [u8], offset: u64) -> Result<usize> {
        self.checked(
            self.device()?
                .read_at(data, offset)
                .await
                .map_err(Into::into),
        )
    }
    pub async fn write_at(&self, data: &[u8], offset: u64) -> Result<()> {
        self.checked(
            self.device()?
                .write_at(data, offset)
                .await
                .map_err(Into::into),
        )
    }
    pub async fn flush_meta(&self) -> Result<()> {
        let result = async {
            self.device()?.flush_meta().await?;
            File::open(&self.path)?.sync_all()?;
            Ok(())
        }
        .await;
        self.checked(result)
    }
}
impl Drop for BlockBackend {
    fn drop(&mut self) {
        if let Some(device) = self.device.take() {
            device.abort();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn handles(path: &Path) -> usize {
        std::fs::read_dir("/proc/self/fd")
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| std::fs::read_link(e.path()).is_ok_and(|p| p == path))
            .count()
    }
    #[tokio::test(flavor = "current_thread")]
    async fn failed_sessions_abort_without_io_or_handle_leak_and_other_volume_survives()
    -> Result<()> {
        let t = tempfile::tempdir()?;
        let path = t.path().join("layer-fault.qcow2");
        let healthy = t.path().join("layer-healthy.qcow2");
        crate::create_image(&path, 8 << 20, None)?;
        crate::create_image(&healthy, 8 << 20, None)?;
        let other = BlockBackend::open(&healthy, false, 0)?;
        other.qcow2_prep_io().await?;
        for op in ["write", "flush"] {
            let disk = BlockBackend::open(&path, false, 0)?;
            disk.qcow2_prep_io().await?;
            assert!(handles(&path) > 0);
            if op == "flush" {
                disk.write_at(&[7; 512], 0).await?;
            }
            crate::file_io::FAULT.with(|f| *f.borrow_mut() = Some((op, 0)));
            let failed = if op == "write" {
                disk.write_at(&[4; 512], 0).await
            } else {
                disk.flush_meta().await
            };
            assert!(failed.is_err());
            assert!(disk.write_at(&[5; 512], 512).await.is_err());
            assert!(disk.flush_meta().await.is_err());
            let before = crate::hash(&path)?;
            drop(disk);
            crate::file_io::FAULT.with(|f| *f.borrow_mut() = None);
            assert_eq!(before, crate::hash(&path)?);
            assert_eq!(handles(&path), 0);
            other.write_at(&[9; 512], 0).await?;
            other.flush_meta().await?;
        }
        Ok(())
    }
}
