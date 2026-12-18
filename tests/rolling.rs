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

#[tokio::test(flavor = "current_thread")]
async fn idle_checkpoint_and_zero_writes_preserve_incremental_chain() -> Result<()> {
    let t = tempfile::tempdir()?;
    let root = t.path().join("source");
    let dst = t.path().join("follower");
    let v = Volume::init(&root, 1 << 30)?;
    let first = v.rolling_begin(32).await?;
    v.rolling_ack(&first)?;
    let before = fs::read(root.join("state.json"))?;
    let modified = fs::metadata(root.join("state.json"))?.modified()?;
    let files = count(&root);
    for _ in 0..20 {
        let checkpoint = v.rolling_begin(32).await?;
        assert_eq!(checkpoint.checkpoint_seq, first.checkpoint_seq);
        assert_eq!(count(&root), files);
        assert_eq!(fs::read(root.join("state.json"))?, before);
        assert_eq!(fs::metadata(root.join("state.json"))?.modified()?, modified);
        v.rolling_ack(&checkpoint)?;
    }
    let checkpoint = v.rolling_begin(32).await?;
    v.rolling_sync_to(&dst, None)?;
    assert_eq!(
        Volume::open(&dst)?.state()?.checkpoint_seq,
        checkpoint.checkpoint_seq
    );
    for i in 1..=10 {
        // Explicit zero writes allocate clusters and must be checkpointed.
        v.write(i * 65536, &[0; 512]).await?;
        assert!(!v.active_is_clean()?);
        let checkpoint = v.rolling_begin(32).await?;
        assert_eq!(checkpoint.layers.len(), i as usize + 1);
        assert_eq!(checkpoint.checkpoint_seq, first.checkpoint_seq + i);
        v.rolling_ack(&checkpoint)?;
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn incremental_transfer_byte_evidence() -> Result<()> {
    let t = tempfile::tempdir()?;
    let root = t.path().join("a");
    let dst = t.path().join("b");
    let v = Volume::init(&root, 20 << 30)?;
    v.write(0, &vec![19; 4 << 20]).await?;
    v.rolling_begin(32).await?;
    let start = std::time::Instant::now();
    let baseline = v.rolling_sync_to(&dst, None)?;
    let baseline_time = start.elapsed();
    v.write(8 << 20, &[20; 512]).await?;
    v.rolling_begin(32).await?;
    let start = std::time::Instant::now();
    let delta = v.rolling_sync_to(&dst, None)?;
    let delta_time = start.elapsed();
    assert!(delta < baseline / 4);
    v.rolling_begin(32).await?;
    let idle = v.rolling_sync_to(&dst, None)?;
    assert_eq!(idle, 0);
    eprintln!(
        "20GiB local file transport: baseline={baseline} bytes {baseline_time:?}; delta={delta} bytes {delta_time:?}; idle={idle} bytes"
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn invalid_budget_is_rejected_even_with_an_inflight_checkpoint() -> Result<()> {
    let t = tempfile::tempdir()?;
    let root = t.path().join("v");
    let v = Volume::init(&root, 8 << 20)?;
    let checkpoint = v.rolling_begin(32).await?;
    let state = fs::read(root.join("state.json"))?;
    let pin = fs::read(root.join("pins/internal-rolling.json"))?;
    for budget in [0, 4, 65, usize::MAX] {
        assert!(v.rolling_begin(budget).await.is_err());
        assert_eq!(fs::read(root.join("state.json"))?, state);
        assert_eq!(fs::read(root.join("pins/internal-rolling.json"))?, pin);
    }
    assert_eq!(
        v.rolling_begin(32).await?.checkpoint_seq,
        checkpoint.checkpoint_seq
    );
    Ok(())
}
