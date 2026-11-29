use localreplica_csi::{Result, Volume};
use std::fs;
#[tokio::test(flavor = "current_thread")]
async fn snapshot_failover_reverse_sync() -> Result<()> {
    let t = tempfile::tempdir()?;
    let a = t.path().join("a");
    let b = t.path().join("b");
    let primary = Volume::init(&a, 64 << 20)?;
    assert!(
        Volume::open(&a).is_err(),
        "concurrent exclusive opener must fail"
    );
    primary.write(0, &vec![17; 8 << 20]).await?;
    primary.snapshot()?;
    let full = primary.sync_to(&b, None)?;
    primary.write(4096, &[34; 4096]).await?;
    primary.snapshot()?;
    assert!(primary.sync_to(&b, Some(65536)).is_err());
    {
        let f = Volume::open(&b)?;
        assert_eq!(f.state()?.layers.len(), 1);
        assert_eq!(f.read(4096, 4096).await?, vec![17; 4096]);
    }
    let delta = primary.sync_to(&b, None)?;
    assert!(delta < full, "full={full}, delta={delta}");
    assert_eq!(primary.sync_to(&b, None)?, 0);
    primary.write(16 << 20, &[51; 4096]).await?;
    {
        let f = Volume::open(&b)?;
        assert!(f.state()?.active.is_none());
        assert!(f.promote(false).is_err());
        f.promote(true)?;
        assert_eq!(f.read(0, 4096).await?, vec![17; 4096]);
        assert_eq!(f.read(4096, 4096).await?, vec![34; 4096]);
        assert_eq!(f.read(16 << 20, 4096).await?, vec![0; 4096]);
        f.write((16 << 20) + 4096, &[68; 4096]).await?;
        f.snapshot()?;
        assert!(f.sync_to(&a, None).is_err(), "old primary still locked");
    }
    primary.demote(true)?;
    drop(primary);
    {
        let f = Volume::open(&b)?;
        f.sync_to(&a, None)?;
    }
    {
        let old = Volume::open(&a)?;
        assert_eq!(old.read(16 << 20, 4096).await?, vec![0; 4096]);
        assert_eq!(old.read((16 << 20) + 4096, 4096).await?, vec![68; 4096]);
    }
    eprintln!("full={full} delta={delta}; interruption, promotion, reverse convergence passed");
    Ok(())
}
#[tokio::test(flavor = "current_thread")]
async fn rejects_corruption_and_bounds() -> Result<()> {
    let t = tempfile::tempdir()?;
    let a = t.path().join("a");
    let b = t.path().join("b");
    let v = Volume::init(&a, 8 << 20)?;
    assert!(v.write(1, &[1; 512]).await.is_err());
    assert!(v.write(8 << 20, &[1; 512]).await.is_err());
    v.write(0, &[7; 4096]).await?;
    let s = v.snapshot()?;
    v.sync_to(&b, None)?;
    fs::write(b.join(&s.layers[0].name), b"corrupt")?;
    assert!(v.sync_to(&b, None).is_err());
    assert!(Volume::open(&b)?.promote(true).is_err());
    assert!(Volume::init(&a, 8 << 20).is_err());
    Ok(())
}
