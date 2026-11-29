use localreplica_csi::{Result, Volume};
#[tokio::test(flavor = "current_thread")]
async fn flatten_preserves_zeroes_history_and_reseeds_follower() -> Result<()> {
    let t = tempfile::tempdir()?;
    let a = t.path().join("a");
    let b = t.path().join("b");
    let v = Volume::init(&a, 8 << 20)?;
    v.write(0, &[17; 65536]).await?;
    v.snapshot()?;
    v.sync_to(&b, None)?;
    v.write(0, &[0; 512]).await?;
    v.snapshot()?;
    v.write(65536, &[34; 512]).await?;
    let before = v.read(0, 131072).await?;
    let old = v.state()?;
    let n = v.compact().await?;
    assert_eq!(n.layers.len(), 1);
    assert_eq!(n.generation, old.generation + 1);
    assert_eq!(v.read(0, 131072).await?, before);
    for l in old.layers {
        assert!(a.join(l.name).exists());
    }
    assert_eq!(std::fs::read_dir(a.join("history"))?.count(), 1);
    assert!(v.sync_to(&b, None).is_err());
    v.reseed_to(&b)?;
    assert_eq!(v.reseed_to(&b)?, 0);
    let f = Volume::open(&b)?;
    f.promote(true)?;
    assert_eq!(f.read(0, 131072).await?, before);
    drop(f);
    v.write(131072, &[51; 512]).await?;
    v.snapshot()?;
    assert_eq!(v.read(131072, 512).await?, vec![51; 512]);
    // New baseline has no dependency: copy only it into a separate volume and promote.
    let c = t.path().join("c");
    std::fs::create_dir(&c)?;
    std::fs::copy(a.join(&n.layers[0].name), c.join(&n.layers[0].name))?;
    let mut base = n;
    base.active = None;
    std::fs::write(c.join("state.json"), serde_json::to_vec(&base)?)?;
    let c = Volume::open(&c)?;
    c.promote(true)?;
    assert_eq!(c.read(0, 131072).await?, before);
    Ok(())
}
