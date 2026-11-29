use localreplica_csi::{Result, Volume, capacity};
#[test]
fn pvc_capacity_is_aligned_without_product_cap() -> Result<()> {
    assert_eq!(capacity::requested(2 << 30, 0)?, 2 << 30);
    assert_eq!(capacity::requested(513, 1024)?, 1024);
    assert!(capacity::requested(513, 1000).is_err());
    assert!(capacity::requested(-1, 0).is_err());
    assert!(capacity::requested(i64::MAX, 0).is_err());
    assert!(capacity::validate(u64::MAX).is_err());
    assert!(capacity::validate(0).is_err());
    Ok(())
}
#[tokio::test(flavor = "current_thread")]
async fn sparse_large_volume_preserves_high_offsets_and_replica_identity() -> Result<()> {
    let t = tempfile::tempdir()?;
    let size = 8u64 << 30;
    let root = t.path().join("source");
    let volume = Volume::init(&root, size)?;
    volume.write(size - 512, &[71; 512]).await?;
    assert_eq!(volume.read(size - 512, 512).await?, vec![71; 512]);
    volume.snapshot()?;
    let dest = t.path().join("replica");
    volume.sync_to(&dest, None)?;
    let replica = Volume::open(&dest)?;
    assert_eq!(replica.state()?.size, size);
    assert_eq!(replica.read(size - 512, 512).await?, vec![71; 512]);
    assert_eq!(replica.read(2 << 30, 512).await?, vec![0; 512]);
    Ok(())
}
