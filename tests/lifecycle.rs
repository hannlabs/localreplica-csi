use localreplica_csi::{Result, Volume};
use std::fs;
#[tokio::test(flavor = "current_thread")]
async fn gc_respects_pins_history_and_backing_chains() -> Result<()> {
    let t = tempfile::tempdir()?;
    let p = t.path().join("a");
    let v = Volume::init(&p, 8 << 20)?;
    v.write(0, &[9; 512]).await?;
    v.snapshot()?;
    v.pin("user-snapshot")?;
    let old = v.state()?;
    v.compact().await?;
    let orphan = "layer-000000.qcow2";
    fs::copy(p.join(&old.layers[0].name), p.join(orphan))?;
    let plan = v.gc(false)?;
    assert!(plan.remove.contains(&orphan.into()));
    assert!(p.join(orphan).exists());
    v.gc(true)?;
    assert!(!p.join(orphan).exists());
    assert!(p.join(&old.layers[0].name).exists());
    v.expire_history()?;
    v.gc(true)?;
    assert!(
        p.join(&old.layers[0].name).exists(),
        "pin must preserve old snapshot"
    );
    assert_eq!(v.read(0, 512).await?, vec![9; 512]);
    fs::remove_file(p.join("pins/user-snapshot.json"))?;
    let r = v.gc(true)?;
    assert!(r.remove.contains(&old.layers[0].name));
    assert_eq!(v.read(0, 512).await?, vec![9; 512]);
    Ok(())
}
#[tokio::test(flavor = "current_thread")]
async fn identity_epoch_and_layout_are_independent() -> Result<()> {
    let t = tempfile::tempdir()?;
    let p = t.path().join("a");
    let f = t.path().join("f");
    let v = Volume::init(&p, 8 << 20)?;
    let s = v.state()?;
    assert_eq!(s.volume_id.len(), 32);
    v.snapshot()?;
    assert_eq!(v.state()?.checkpoint_seq, 1);
    assert_eq!(v.state()?.writer_epoch, s.writer_epoch);
    v.compact().await?;
    assert_eq!(v.state()?.writer_epoch, s.writer_epoch);
    v.sync_to(&f, None)?;
    let f = Volume::open(&f)?;
    f.promote(true)?;
    assert_eq!(f.state()?.volume_id, s.volume_id);
    assert_eq!(f.state()?.writer_epoch, s.writer_epoch + 1);
    Ok(())
}
#[tokio::test(flavor = "current_thread")]
async fn corrupt_roots_abort_before_any_deletion() -> Result<()> {
    let t = tempfile::tempdir()?;
    let p = t.path().join("a");
    let v = Volume::init(&p, 8 << 20)?;
    v.snapshot()?;
    let state = v.state()?;
    let orphan = p.join("layer-000000.qcow2");
    fs::copy(p.join(&state.layers[0].name), &orphan)?;
    fs::create_dir(p.join("pins"))?;
    fs::write(p.join("pins/bad.json"), b"invalid")?;
    assert!(v.gc(true).is_err());
    assert!(orphan.exists());
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn interrupted_manifest_temps_do_not_wedge_gc_or_release_published_pin() -> Result<()> {
    let t = tempfile::tempdir()?;
    let root = t.path().join("a");
    let v = Volume::init(&root, 8 << 20)?;
    v.write(0, &[21; 512]).await?;
    let point = v.snapshot()?;
    v.pin("retained")?;
    v.compact().await?;
    let published = fs::read(root.join("pins/retained.json"))?;
    fs::write(root.join("pins/retained.json.tmp"), b"{")?;
    fs::write(root.join("pins/unpublished.json.tmp"), b"partial")?;
    fs::write(root.join("history/layer-123.qcow2.json.tmp"), b"{")?;
    v.gc(true)?;
    assert_eq!(fs::read(root.join("pins/retained.json"))?, published);
    assert!(root.join(&point.layers[0].name).exists());
    assert!(!root.join("pins/retained.json.tmp").exists());
    v.expire_history()?;
    drop(v);
    fs::write(root.join("pins/interrupted.json.tmp"), b"{")?;
    let v = Volume::open(&root)?;
    assert!(!root.join("pins/interrupted.json.tmp").exists());
    assert_eq!(v.read(0, 512).await?, vec![21; 512]);
    fs::write(root.join("pins/internal-unknown.json.tmp"), b"unknown")?;
    assert!(v.gc(true).is_err());
    assert!(root.join("pins/internal-unknown.json.tmp").exists());
    fs::remove_file(root.join("pins/internal-unknown.json.tmp"))?;
    let external = t.path().join("external");
    fs::write(&external, b"keep")?;
    std::os::unix::fs::symlink(&external, root.join("pins/unsafe.json.tmp"))?;
    assert!(v.gc(true).is_err());
    assert_eq!(fs::read(external)?, b"keep");
    Ok(())
}
