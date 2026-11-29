use localreplica_csi::{Result, Volume};
use std::fs;
#[tokio::test(flavor = "current_thread")]
async fn recovery_requires_ack_and_preserves_checkpoint_and_pin() -> Result<()> {
    let t = tempfile::tempdir()?;
    let a = t.path().join("a");
    let v = Volume::init(&a, 8 << 20)?;
    v.write(0, &[3; 512]).await?;
    let pinned = v.rolling_begin(8).await?;
    v.write(0, &[4; 512]).await?;
    fs::write(a.join("io-health"), b"1")?;
    assert!(Volume::recover(&a, true).is_err()); // live volume lock
    drop(v);
    assert!(Volume::open(&a).is_err());
    assert!(Volume::recover(&a, false).is_err());
    let state = Volume::recover(&a, true)?;
    assert!(state.active.is_none());
    assert_eq!(state.checkpoint_seq, pinned.checkpoint_seq);
    assert!(a.join("pins/internal-rolling.json").exists());
    let v = Volume::open(&a)?;
    assert_eq!(v.read(0, 512).await?, vec![3; 512]);
    v.rolling_sync_to(&t.path().join("b"), None)?;
    v.promote(true)?;
    assert_eq!(v.state()?.writer_epoch, pinned.writer_epoch + 1);
    v.write(512, &[5; 512]).await?;
    Ok(())
}
#[tokio::test(flavor = "current_thread")]
async fn corrupt_or_absent_checkpoint_cannot_clear_failure() -> Result<()> {
    let t = tempfile::tempdir()?;
    let a = t.path().join("a");
    let v = Volume::init(&a, 8 << 20)?;
    drop(v);
    fs::write(a.join("io-health"), b"1")?;
    assert!(Volume::recover(&a, true).is_err());
    assert_eq!(fs::read(a.join("io-health"))?, b"1");
    let b = t.path().join("b");
    let v = Volume::init(&b, 8 << 20)?;
    let s = v.rolling_begin(8).await?;
    drop(v);
    fs::write(b.join("io-health"), b"1")?;
    fs::write(b.join(&s.layers[0].name), b"corrupt")?;
    assert!(Volume::recover(&b, true).is_err());
    assert!(Volume::open(&b).is_err());
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn failed_commit_blocks_held_volume_until_reopen_replays() -> Result<()> {
    let t = tempfile::tempdir()?;
    let root = t.path().join("held");
    let v = Volume::init(&root, 8 << 20)?;
    v.write(0, &[17; 512]).await?;
    fs::create_dir(root.join("state.json.tmp"))?;
    assert!(v.snapshot().is_err());
    assert!(root.join("state.commit.json").exists());
    assert!(v.write(0, &[99; 512]).await.is_err());
    assert!(v.gc(true).is_err());
    assert!(v.pin("user").is_err());
    assert!(v.snapshot().is_err());
    assert!(v.sync_to(&t.path().join("destination"), None).is_err());
    fs::remove_dir(root.join("state.json.tmp"))?;
    drop(v);
    let v = Volume::open(&root)?;
    assert!(!root.join("state.commit.json").exists());
    assert_eq!(v.state()?.checkpoint_seq, 1);
    assert_eq!(v.read(0, 512).await?, vec![17; 512]);
    v.write(512, &[18; 512]).await?;
    v.gc(true)?;
    assert_eq!(v.read(512, 512).await?, vec![18; 512]);
    Ok(())
}
