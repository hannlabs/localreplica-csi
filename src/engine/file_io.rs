//! Exact buffered I/O: propagate short reads/writes and persistence errors.
use qcow2_rs::{error::Qcow2Result, ops::Qcow2IoOps};
use std::{
    fs::{File, OpenOptions},
    os::unix::fs::FileExt,
    path::Path,
};
pub struct FileIo(File);
#[cfg(test)]
thread_local! { pub(crate) static FAULT: std::cell::RefCell<Option<(&'static str, u64)>> = const { std::cell::RefCell::new(None) }; }
#[cfg(test)]
fn inject(op: &str) -> std::io::Result<()> {
    FAULT.with(|fault| {
        let mut f = fault.borrow_mut();
        if let Some((wanted, remaining)) = f.as_mut()
            && *wanted == op
        {
            if *remaining == 0 {
                return Err(std::io::Error::from_raw_os_error(libc::ENOSPC));
            }
            *remaining -= 1;
        }
        Ok(())
    })
}
impl FileIo {
    pub fn open(p: &Path, ro: bool) -> std::io::Result<Self> {
        Ok(Self(OpenOptions::new().read(true).write(!ro).open(p)?))
    }
}
impl Qcow2IoOps for FileIo {
    async fn read_to(&self, o: u64, b: &mut [u8]) -> Qcow2Result<usize> {
        self.0.read_exact_at(b, o)?;
        Ok(b.len())
    }
    async fn write_from(&self, o: u64, b: &[u8]) -> Qcow2Result<()> {
        #[cfg(test)]
        inject("write")?;
        self.0.write_all_at(b, o)?;
        Ok(())
    }
    async fn fsync(&self, _: u64, _: usize, _: u32) -> Qcow2Result<()> {
        #[cfg(test)]
        inject("flush")?;
        self.0.sync_all()?;
        Ok(())
    }
    async fn fallocate(&self, o: u64, len: usize, _: u32) -> Qcow2Result<()> {
        let zeros = [0u8; 65536];
        let mut done = 0;
        while done < len {
            let n = (len - done).min(zeros.len());
            #[cfg(test)]
            inject("write")?;
            self.0.write_all_at(&zeros[..n], o + done as u64)?;
            done += n;
        }
        Ok(())
    }
}
