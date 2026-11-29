//! Node-local journal: reserve identity/device before side effects and reconcile on retry.
use crate::Result;
use rusqlite::{Connection, OptionalExtension, params};
use std::path::Path;
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct LocalVolume {
    pub id: String,
    pub bytes: u64,
    pub device: u32,
    pub phase: String,
    pub staging: String,
}
pub struct Store(pub Connection);
impl Store {
    pub fn open(path: &Path) -> Result<Self> {
        let c = Connection::open(path)?;
        c.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; PRAGMA foreign_keys=ON;
          CREATE TABLE IF NOT EXISTS schema_version(version INTEGER NOT NULL);
          INSERT INTO schema_version SELECT 1 WHERE NOT EXISTS (SELECT 1 FROM schema_version);
          CREATE TABLE IF NOT EXISTS volumes(id TEXT PRIMARY KEY,bytes INTEGER NOT NULL,device INTEGER UNIQUE NOT NULL,phase TEXT NOT NULL,staging TEXT NOT NULL);
          CREATE TABLE IF NOT EXISTS replication_jobs(id TEXT PRIMARY KEY REFERENCES volumes(id),phase TEXT NOT NULL,next_due INTEGER NOT NULL,attempts INTEGER NOT NULL,checkpoint INTEGER NOT NULL,epoch INTEGER NOT NULL,error TEXT NOT NULL);
          CREATE TABLE IF NOT EXISTS publishes(target TEXT PRIMARY KEY,volume_id TEXT NOT NULL REFERENCES volumes(id),readonly INTEGER NOT NULL);")?;
        let version: i64 = c.query_row("SELECT version FROM schema_version", [], |r| r.get(0))?;
        if version != 1 {
            return Err(crate::error("unsupported node metadata version"));
        }
        Ok(Self(c))
    }
    pub fn get(&self, id: &str) -> Result<Option<LocalVolume>> {
        Ok(self
            .0
            .query_row(
                "SELECT id,bytes,device,phase,staging FROM volumes WHERE id=?",
                [id],
                |r| {
                    Ok(LocalVolume {
                        id: r.get(0)?,
                        bytes: r.get(1)?,
                        device: r.get(2)?,
                        phase: r.get(3)?,
                        staging: r.get(4)?,
                    })
                },
            )
            .optional()?)
    }
    pub fn list(&self) -> Result<Vec<LocalVolume>> {
        let mut s = self
            .0
            .prepare("SELECT id,bytes,device,phase,staging FROM volumes ORDER BY id")?;
        Ok(s.query_map([], |r| {
            Ok(LocalVolume {
                id: r.get(0)?,
                bytes: r.get(1)?,
                device: r.get(2)?,
                phase: r.get(3)?,
                staging: r.get(4)?,
            })
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?)
    }
    pub fn reserve(&self, v: &LocalVolume) -> Result<()> {
        self.0.execute(
            "INSERT INTO volumes VALUES(?,?,?,?,?)",
            params![v.id, v.bytes, v.device, v.phase, v.staging],
        )?;
        Ok(())
    }
    pub fn phase(&self, id: &str, phase: &str, staging: &str) -> Result<()> {
        self.0.execute(
            "UPDATE volumes SET phase=?,staging=? WHERE id=?",
            params![phase, staging, id],
        )?;
        Ok(())
    }
    pub fn publications(&self, id: &str) -> Result<Vec<String>> {
        let mut s = self
            .0
            .prepare("SELECT target FROM publishes WHERE volume_id=?")?;
        Ok(s.query_map([id], |r| r.get(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?)
    }
    pub fn publish(&self, id: &str, target: &str, readonly: bool) -> Result<()> {
        let old: Option<(String, bool)> = self
            .0
            .query_row(
                "SELECT volume_id,readonly FROM publishes WHERE target=?",
                [target],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        if let Some((owner, ro)) = old {
            if owner != id || ro != readonly {
                return Err(crate::error("publish target already reserved differently"));
            }
        } else {
            self.0.execute(
                "INSERT INTO publishes VALUES(?,?,?)",
                params![target, id, readonly],
            )?;
        }
        Ok(())
    }
    pub fn unpublish(&self, id: &str, target: &str) -> Result<()> {
        self.0.execute(
            "DELETE FROM publishes WHERE volume_id=? AND target=?",
            params![id, target],
        )?;
        Ok(())
    }
    pub fn start_replication(&self, id: &str, now: u64) -> Result<bool> {
        let tx = self.0.unchecked_transaction()?;
        let due: Option<u64> = tx
            .query_row(
                "SELECT next_due FROM replication_jobs WHERE id=?",
                [id],
                |r| r.get(0),
            )
            .optional()?;
        if due.is_some_and(|due| due > now) {
            return Ok(false);
        }
        // The runner owns the in-memory per-volume task slot. Persist before side effects.
        tx.execute("INSERT INTO replication_jobs VALUES(?,'Running',?,0,0,0,'') ON CONFLICT(id) DO UPDATE SET phase='Running'",params![id,now])?;
        tx.commit()?;
        Ok(true)
    }
    pub fn finish_replication(
        &self,
        id: &str,
        now: u64,
        interval: u64,
        result: &std::result::Result<crate::State, String>,
    ) -> Result<()> {
        match result {
            Ok(state) => {
                self.0.execute("UPDATE replication_jobs SET phase='Acknowledged',next_due=?,attempts=0,checkpoint=?,epoch=?,error='' WHERE id=?",params![now+interval,state.checkpoint_seq,state.writer_epoch,id])?;
            }
            Err(e) => {
                self.0.execute("UPDATE replication_jobs SET phase='Retrying',next_due=?,attempts=attempts+1,error=? WHERE id=?",params![now+interval.clamp(1,30),e,id])?;
            }
        }
        Ok(())
    }
    pub fn delete(&self, id: &str) -> Result<()> {
        let tx = self.0.unchecked_transaction()?;
        tx.execute("DELETE FROM replication_jobs WHERE id=?", [id])?;
        tx.execute("DELETE FROM volumes WHERE id=?", [id])?;
        tx.commit()?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn durable_reservations_conflicts_and_safe_deletion() -> Result<()> {
        let t = tempfile::tempdir()?;
        let db = t.path().join("node.db");
        let store = Store::open(&db)?;
        let a = LocalVolume {
            id: "vol-a".into(),
            bytes: 64 << 20,
            device: 0,
            phase: "Reserved".into(),
            staging: String::new(),
        };
        store.reserve(&a)?;
        let mut b = a.clone();
        b.id = "vol-b".into();
        assert!(store.reserve(&b).is_err());
        store.publish("vol-a", "/target", false)?;
        store.publish("vol-a", "/target", false)?;
        assert!(store.publish("vol-a", "/target", true).is_err());
        assert!(store.delete("vol-a").is_err());
        drop(store);
        let store = Store::open(&db)?;
        assert_eq!(store.get("vol-a")?.unwrap().device, 0);
        assert_eq!(store.publications("vol-a")?, vec!["/target"]);
        store.unpublish("vol-a", "/target")?;
        store.delete("vol-a")?;
        assert!(store.get("vol-a")?.is_none());
        Ok(())
    }
    #[test]
    fn refuses_unknown_schema() -> Result<()> {
        let t = tempfile::tempdir()?;
        let db = t.path().join("node.db");
        let store = Store::open(&db)?;
        store
            .0
            .execute("UPDATE schema_version SET version=99", [])?;
        drop(store);
        assert!(Store::open(&db).is_err());
        Ok(())
    }
}

#[cfg(test)]
mod replication_tests {
    use super::*;
    #[test]
    fn retry_intent_survives_restart_and_delete_is_transactional() -> Result<()> {
        let t = tempfile::tempdir()?;
        let path = t.path().join("node.db");
        let store = Store::open(&path)?;
        store.reserve(&LocalVolume {
            id: "vol-task".into(),
            bytes: 64 << 20,
            device: 0,
            phase: "Detached".into(),
            staging: String::new(),
        })?;
        assert!(store.start_replication("vol-task", 100)?);
        drop(store);
        let store = Store::open(&path)?;
        assert!(store.start_replication("vol-task", 101)?);
        store.finish_replication("vol-task", 101, 30, &Err("disconnected".into()))?;
        assert!(!store.start_replication("vol-task", 102)?);
        assert!(store.start_replication("vol-task", 131)?);
        store.publish("vol-task", "/target", false)?;
        assert!(store.delete("vol-task").is_err());
        let phase: String = store.0.query_row(
            "SELECT phase FROM replication_jobs WHERE id='vol-task'",
            [],
            |r| r.get(0),
        )?;
        assert_eq!(phase, "Running");
        store.unpublish("vol-task", "/target")?;
        store.delete("vol-task")?;
        let count: u64 = store
            .0
            .query_row("SELECT count(*) FROM replication_jobs", [], |r| r.get(0))?;
        assert_eq!(count, 0);
        Ok(())
    }
}
