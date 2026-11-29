use localreplica_csi::{Result, Volume};
use std::fs;
fn count(p: &std::path::Path) -> usize {
    fs::read_dir(p)
        .unwrap()
        .filter_map(|e| e.ok())
        .filter(|e| e.path().extension().and_then(|x| x.to_str()) == Some("qcow2"))
        .count()
}
#[tokio::test(flavor = "current_thread")]
async fn coalesce_retry_restart_and_bounded_mirror_files() -> Result<()> {
    let t = tempfile::tempdir()?;
    let a = t.path().join("a");
    let b = t.path().join("b");
    let mut v = Volume::init(&a, 8 << 20)?;
    for byte in 1..=8u8 {
        v.write(0, &[byte; 512]).await?;
        let checkpoint = v.rolling_begin(8).await?;
        let files = count(&a);
        for _ in 0..10 {
            assert_eq!(
                v.rolling_begin(8).await?.checkpoint_seq,
                checkpoint.checkpoint_seq
            );
            assert_eq!(count(&a), files);
        }
        assert!(v.snapshot().is_err());
        assert!(v.compact().await.is_err());
        v.write(512, &[byte; 512]).await?;
        assert!(v.rolling_sync_to(&b, Some(1)).is_err());
        v.gc(true)?;
        drop(v);
        v = Volume::open(&a)?;
        assert_eq!(
            v.rolling_begin(8).await?.checkpoint_seq,
            checkpoint.checkpoint_seq
        );
        v.rolling_sync_to(&b, None)?;
        assert!(!a.join("pins/internal-rolling.json").exists());
        let f = Volume::open(&b)?;
        assert_eq!(f.read(0, 512).await?, vec![byte; 512]);
        assert!(count(&a) <= 8);
        assert!(count(&b) <= 8);
    }
    Ok(())
}
#[tokio::test(flavor = "current_thread")]
async fn pinned_history_exhausts_budget_without_deleting_or_sealing() -> Result<()> {
    let t = tempfile::tempdir()?;
    let a = t.path().join("a");
    let v = Volume::init(&a, 8 << 20)?;
    v.write(0, &[1; 512]).await?;
    v.snapshot()?;
    v.pin("user-checkpoint")?;
    v.compact().await?;
    let before = fs::read(a.join("state.json"))?;
    assert!(v.rolling_begin(5).await.is_err());
    assert_eq!(fs::read(a.join("state.json"))?, before);
    assert!(a.join("pins/user-checkpoint.json").exists());
    v.write(512, &[2; 512]).await?;
    Ok(())
}
