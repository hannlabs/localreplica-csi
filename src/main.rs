use localreplica_csi::{Result, Volume};
use std::{env, io, path::Path};
fn bad() -> io::Error {
    io::Error::other(
        "usage: localreplica-csi recover DIR --discard-active | receive-once DIR ADDR VOLUME_ID CERT KEY CA | [online-]network-push DIR ADDR SERVER_NAME CERT KEY CA | rolling-begin DIR [MAX_FILES] | online-rolling-begin DIR | rolling-sync DIR DEST | gc DIR [--apply] | expire-history DIR --ack-discard | pin DIR ID | compact DIR | online-compact DIR | sync DIR DEST [--reseed] | online-snapshot DIR | nbd DIR /dev/nbdN | demo NEW_DIR | init DIR BYTES | write DIR OFFSET BYTE LENGTH | read DIR OFFSET LENGTH | snapshot DIR | sync DIR DEST | status DIR | promote DIR --ack-fenced | demote DIR --discard-uncheckpointed",
    )
}
#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<()> {
    let a: Vec<String> = env::args().skip(1).collect();
    if a.first().is_some_and(|a| a == "crd") {
        println!(
            "{}",
            serde_json::to_string_pretty(&localreplica_csi::cluster::crd())?
        );
        return Ok(());
    }
    if a.len() < 2 {
        return Err(bad().into());
    }
    let p = Path::new(&a[1]);
    match a[0].as_str() {
        "controller" if a.len() == 2 => {
            let driver =
                localreplica_csi::driver::Driver::controller(kube::Client::try_default().await?);
            let mut coordinator = tokio::spawn(driver.clone().reconcile_failovers());
            let mut webhook =
                localreplica_csi::kubernetes::webhook::spawn_from_env(driver.clone()).await?;
            tokio::select! {
                result = driver.serve(p) => {
                    coordinator.abort();
                    if let Some(w) = webhook {
                        w.abort();
                    }
                    result?;
                }
                result = &mut coordinator => {
                    if let Some(w) = webhook {
                        w.abort();
                    }
                    return Err(io::Error::other(format!("failover coordinator stopped: {result:?}")).into());
                }
                result = async {
                    match webhook.as_mut() {
                        Some(w) => w.await,
                        None => std::future::pending().await,
                    }
                } => {
                    coordinator.abort();
                    return Err(io::Error::other(format!("admission webhook stopped: {result:?}")).into());
                }
            }
        }
        "agent" if a.len() == 5 => {
            let agent = localreplica_csi::agent::Agent::open(p, &a[2], Path::new(&a[4]))?;
            let driver =
                localreplica_csi::driver::Driver::node(kube::Client::try_default().await?, agent);
            let mut background = tokio::spawn(driver.clone().reconcile());
            tokio::select! {
                result=driver.serve(Path::new(&a[3]))=>{background.abort();result?;},
                result=&mut background=>{return Err(io::Error::other(format!("agent reconciliation stopped: {result:?}")).into());}
            }
        }
        "recover" if a.len() == 3 && a[2] == "--discard-active" => {
            println!(
                "{}",
                serde_json::to_string_pretty(&Volume::recover(p, true)?)?
            );
        }
        "receive-once" if a.len() == 7 => {
            let state = localreplica_csi::transport::listen_once(
                p,
                &a[2],
                &a[3],
                Path::new(&a[4]),
                Path::new(&a[5]),
                Path::new(&a[6]),
            )?;
            println!("{}", serde_json::to_string_pretty(&state)?);
        }
        "network-push" | "online-network-push" if a.len() == 7 => {
            let owner = if a[0] == "network-push" {
                Some(Volume::open(p)?)
            } else {
                None
            };
            let checkpoint = localreplica_csi::transport::push(
                p,
                &a[2],
                &a[3],
                Path::new(&a[4]),
                Path::new(&a[5]),
                Path::new(&a[6]),
            )?;
            if let Some(owner) = owner {
                owner.rolling_ack(&checkpoint)?;
            } else {
                localreplica_csi::control::rolling_ack(p, &checkpoint)?;
            }
            println!("checkpoint_seq={}", checkpoint.checkpoint_seq);
        }
        "rolling-begin" if a.len() == 2 || a.len() == 3 => {
            let max = if a.len() == 3 { a[2].parse()? } else { 8 };
            println!(
                "{}",
                serde_json::to_string_pretty(&Volume::open(p)?.rolling_begin(max).await?)?
            );
        }
        "rolling-sync" if a.len() == 3 => {
            println!(
                "copied_bytes={}",
                Volume::open(p)?.rolling_sync_to(Path::new(&a[2]), None)?
            );
        }
        "online-rolling-begin" if a.len() == 2 => {
            println!(
                "{}",
                serde_json::to_string_pretty(&localreplica_csi::control::rolling_begin(p)?)?
            );
        }
        "gc" if a.len() == 2 || (a.len() == 3 && a[2] == "--apply") => {
            println!(
                "{}",
                serde_json::to_string_pretty(&Volume::open(p)?.gc(a.len() == 3)?)?
            );
        }
        "expire-history" if a.len() == 3 && a[2] == "--ack-discard" => {
            println!("{}", Volume::open(p)?.expire_history()?);
        }
        "pin" if a.len() == 3 => {
            Volume::open(p)?.pin(&a[2])?;
        }
        "compact" if a.len() == 2 => {
            println!(
                "{}",
                serde_json::to_string_pretty(&Volume::open(p)?.compact().await?)?
            );
        }
        "online-compact" if a.len() == 2 => {
            println!(
                "{}",
                serde_json::to_string_pretty(&localreplica_csi::control::compact(p)?)?
            );
        }
        "sync" if a.len() == 4 && a[3] == "--reseed" => {
            println!(
                "copied_bytes={}",
                Volume::open(p)?.reseed_to(Path::new(&a[2]))?
            );
        }
        "online-snapshot" if a.len() == 2 => {
            println!(
                "{}",
                serde_json::to_string_pretty(&localreplica_csi::control::snapshot(p)?)?
            );
        }
        "nbd" if a.len() == 3 => {
            localreplica_csi::nbd::attach(p, Path::new(&a[2]))?;
        }
        "demo" if a.len() == 2 => {
            println!(
                "{}",
                serde_json::to_string_pretty(&localreplica_csi::demo(p).await?)?
            );
        }
        "init" if a.len() == 3 => {
            Volume::init(p, a[2].parse()?)?;
        }
        "write" if a.len() == 5 => {
            let n: usize = a[4].parse()?;
            if n > 8 << 20 {
                return Err(io::Error::other("maximum write request 8MiB").into());
            }
            Volume::open(p)?
                .write(a[2].parse()?, &vec![a[3].parse()?; n])
                .await?;
        }
        "read" if a.len() == 4 => {
            let n: usize = a[3].parse()?;
            if n > 8 << 20 {
                return Err(io::Error::other("maximum read request 8MiB").into());
            }
            let b = Volume::open(p)?.read(a[2].parse()?, n).await?;
            println!("{}", serde_json::to_string(&b)?);
        }
        "snapshot" if a.len() == 2 => {
            println!(
                "{}",
                serde_json::to_string_pretty(&Volume::open(p)?.snapshot()?)?
            );
        }
        "sync" if a.len() == 3 => {
            println!(
                "copied_bytes={}",
                Volume::open(p)?.sync_to(Path::new(&a[2]), None)?
            );
        }
        "status" if a.len() == 2 => {
            println!(
                "{}",
                serde_json::to_string_pretty(&Volume::open(p)?.state()?)?
            );
        }
        "promote" if a.len() == 3 && a[2] == "--ack-fenced" => {
            Volume::open(p)?.promote(true)?;
        }
        "demote" if a.len() == 3 && a[2] == "--discard-uncheckpointed" => {
            Volume::open(p)?.demote(true)?;
        }
        _ => return Err(bad().into()),
    }
    Ok(())
}
