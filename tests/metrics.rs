use localreplica_csi::{
    Result, Volume,
    metrics::{Exporter, Operation, Text},
};
use std::sync::atomic::Ordering;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[tokio::test]
async fn http_serves_cached_inventory_with_freshness_and_fragmented_requests() -> Result<()> {
    let exporter = Exporter::new("node");
    let mut text = Text::default();
    text.sample(
        "localreplica_test_value",
        &[("node", "quote\"slash\\newline\n")],
        7,
    );
    exporter.publish(text.render());
    let previous = exporter.last_success.load(Ordering::Relaxed);
    exporter.failed();
    assert_eq!(exporter.last_success.load(Ordering::Relaxed), previous);
    assert!(
        exporter
            .render()
            .contains("localreplica_metrics_collection_success 0\n")
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let server = tokio::spawn(exporter.clone().serve(listener));
    for (path, status) in [("/metrics", "200 OK"), ("/unknown", "404 Not Found")] {
        let mut client = tokio::net::TcpStream::connect(address).await?;
        client.write_all(b"GET ").await?;
        tokio::task::yield_now().await;
        client
            .write_all(format!("{path} HTTP/1.1\r\nHost: test\r\n\r\n").as_bytes())
            .await?;
        let mut response = String::new();
        tokio::time::timeout(
            std::time::Duration::from_secs(2),
            client.read_to_string(&mut response),
        )
        .await??;
        assert!(response.starts_with(&format!("HTTP/1.1 {status}")));
        if path == "/metrics" {
            assert!(response.contains("quote\\\"slash\\\\newline\\n"));
            assert!(response.contains("localreplica_test_value{"));
        }
    }
    server.abort();
    // This artifact can be fed to promtool check metrics by the verification command.
    if let Ok(path) = std::env::var("LOCALREPLICA_TEST_METRICS_OUTPUT") {
        std::fs::write(path, exporter.render())?;
    }
    Ok(())
}
#[tokio::test]
async fn checkpoint_timestamp_survives_restart_retry_and_replication() -> Result<()> {
    let t = tempfile::tempdir()?;
    let root = t.path().join("source");
    let v = Volume::init(&root, 8 << 20)?;
    let state = serde_json::to_value(v.state()?)?;
    assert_eq!(state["checkpoint_created_at"], 0);
    for field in [
        "volume_id",
        "writer_epoch",
        "checkpoint_seq",
        "checkpoint_created_at",
    ] {
        let mut invalid = state.clone();
        invalid.as_object_mut().unwrap().remove(field);
        assert!(serde_json::from_value::<localreplica_csi::State>(invalid).is_err());
    }
    v.write(0, &[4; 512]).await?;
    v.snapshot()?;
    let state = v.rolling_begin(8).await?;
    assert!(state.checkpoint_created_at > 0);
    let repeated = v.rolling_begin(8).await?;
    assert_eq!(state.checkpoint_created_at, repeated.checkpoint_created_at);
    assert!(v.snapshot().is_err());
    let follower = t.path().join("follower");
    v.rolling_sync_to(&follower, None)?;
    let copy = Volume::open(&follower)?;
    assert_eq!(
        copy.state()?.checkpoint_created_at,
        state.checkpoint_created_at
    );
    drop(copy);
    drop(v);
    let reopened = Volume::open(&root)?;
    assert_eq!(
        reopened.state()?.checkpoint_created_at,
        state.checkpoint_created_at
    );
    let rendered = Exporter::new("node").render();
    assert!(rendered.contains("localreplica_operation_errors_total{operation=\"snapshot\"} 1"));
    assert!(rendered.contains(
        "localreplica_operation_duration_seconds_bucket{operation=\"snapshot\",le=\"+Inf\"}"
    ));
    Ok(())
}
#[test]
fn uncompleted_operation_is_an_error_and_histogram_is_cumulative() {
    {
        let _operation = Operation::new("test_failed_operation");
    }
    let mut op = Operation::new("test_success_operation");
    op.finish(true);
    drop(op);
    let metrics = Exporter::new("controller").render();
    assert!(
        metrics.contains(
            "localreplica_operation_errors_total{operation=\"test_failed_operation\"} 1\n"
        )
    );
    assert!(
        metrics.contains(
            "localreplica_operation_errors_total{operation=\"test_success_operation\"} 0\n"
        )
    );
    assert!(metrics.contains("localreplica_operation_duration_seconds_bucket{operation=\"test_success_operation\",le=\"+Inf\"} 1\n"));
}

#[test]
fn stalled_operation_remains_visible_without_completed_requests() {
    let op = Operation::new("test_stalled_operation");
    let metrics = Exporter::new("node").render();
    assert!(
        metrics
            .contains("localreplica_operation_inflight{operation=\"test_stalled_operation\"} 1\n")
    );
    assert!(metrics.contains(
        "localreplica_operation_duration_seconds_count{operation=\"test_stalled_operation\"} 0\n"
    ));
    drop(op);
    assert!(
        Exporter::new("node")
            .render()
            .contains("localreplica_operation_inflight{operation=\"test_stalled_operation\"} 0\n")
    );
}
