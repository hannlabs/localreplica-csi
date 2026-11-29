//! Bounded process instrumentation and cached Prometheus text exposition.
//! Scrapes never acquire the agent lock or read volume files.
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, OnceLock, RwLock},
    time::{Instant, SystemTime, UNIX_EPOCH},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};
const BUCKETS: [f64; 9] = [0.001, 0.005, 0.025, 0.1, 0.5, 1., 5., 30., 300.];
#[derive(Default)]
struct Stats {
    count: u64,
    errors: u64,
    sum: f64,
    buckets: [u64; 9],
    active: BTreeMap<u64, Instant>,
}
#[derive(Default)]
struct Registry {
    operations: BTreeMap<&'static str, Stats>,
    counters: BTreeMap<&'static str, u64>,
}
static NEXT_OPERATION: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static LAST_RECONCILE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static REGISTRY: OnceLock<Mutex<Registry>> = OnceLock::new();
fn registry() -> &'static Mutex<Registry> {
    REGISTRY.get_or_init(|| {
        Mutex::new(Registry {
            counters: [
                "localreplica_space_rejections_total",
                "localreplica_replication_sent_bytes_total",
                "localreplica_replication_received_bytes_total",
                "localreplica_nbd_read_bytes_total",
                "localreplica_nbd_written_bytes_total",
                "localreplica_gc_reclaimed_bytes_total",
                "localreplica_nbd_unexpected_exits_total",
                "localreplica_metrics_collection_errors_total",
            ]
            .into_iter()
            .map(|n| (n, 0))
            .collect(),
            operations: [
                "nbd_read",
                "nbd_write",
                "nbd_flush",
                "nbd_zero",
                "nbd_other",
                "snapshot",
                "compact",
                "gc",
                "online_snapshot",
                "online_compact",
                "online_rolling",
                "online_ack",
                "replication_send",
                "replication_receive",
                "reconcile",
            ]
            .into_iter()
            .map(|n| (n, Stats::default()))
            .collect(),
        })
    })
}
pub fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}
pub fn increment(name: &'static str, amount: u64) {
    if let Ok(mut r) = registry().lock() {
        *r.counters.entry(name).or_default() += amount;
    }
}
/// Errors, including early returns, count unless completion is explicitly recorded.
pub struct Operation {
    name: &'static str,
    id: u64,
    start: Instant,
    ok: bool,
}
impl Operation {
    pub fn new(name: &'static str) -> Self {
        let start = Instant::now();
        let id = NEXT_OPERATION.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        if let Ok(mut r) = registry().lock() {
            r.operations
                .entry(name)
                .or_default()
                .active
                .insert(id, start);
        }
        Self {
            name,
            id,
            start,
            ok: false,
        }
    }
    pub fn finish(&mut self, ok: bool) {
        self.ok = ok;
    }
}
impl Drop for Operation {
    fn drop(&mut self) {
        let elapsed = self.start.elapsed().as_secs_f64();
        if self.name == "reconcile" && self.ok {
            LAST_RECONCILE.store(now(), std::sync::atomic::Ordering::Relaxed);
        }
        if let Ok(mut r) = registry().lock() {
            let s = r.operations.entry(self.name).or_default();
            s.active.remove(&self.id);
            s.count += 1;
            s.errors += u64::from(!self.ok);
            s.sum += elapsed;
            for (i, b) in BUCKETS.iter().enumerate() {
                if elapsed <= *b {
                    s.buckets[i] += 1;
                }
            }
        }
    }
}
pub fn escape(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('\n', "\\n")
        .replace('"', "\\\"")
}
#[derive(Default)]
pub struct Text {
    families: BTreeMap<&'static str, (&'static str, Vec<String>)>,
}
impl Text {
    pub fn sample(
        &mut self,
        name: &'static str,
        labels: &[(&str, &str)],
        value: impl std::fmt::Display,
    ) {
        let ls = labels
            .iter()
            .map(|(k, v)| format!("{k}=\"{}\"", escape(v)))
            .collect::<Vec<_>>()
            .join(",");
        let suffix = if ls.is_empty() {
            String::new()
        } else {
            format!("{{{ls}}}")
        };
        self.families
            .entry(name)
            .or_insert(("gauge", vec![]))
            .1
            .push(format!("{name}{suffix} {value}\n"));
    }
    pub fn render(self) -> String {
        let mut s = String::new();
        for (name, (kind, rows)) in self.families {
            s += &format!("# HELP {name} LocalReplica {name}.\n# TYPE {name} {kind}\n");
            for row in rows {
                s += &row;
            }
        }
        s
    }
}
fn process_metrics() -> String {
    let mut s = format!(
        "# HELP localreplica_reconcile_last_success_timestamp_seconds Last complete error-free node reconciliation.\n# TYPE localreplica_reconcile_last_success_timestamp_seconds gauge\nlocalreplica_reconcile_last_success_timestamp_seconds {}\n",
        LAST_RECONCILE.load(std::sync::atomic::Ordering::Relaxed)
    );
    if let Ok(r) = registry().lock() {
        let mut inflight = Text::default();
        for (name, stats) in &r.operations {
            inflight.sample(
                "localreplica_operation_inflight",
                &[("operation", name)],
                stats.active.len(),
            );
            let oldest = stats
                .active
                .values()
                .map(|start| start.elapsed().as_secs_f64())
                .fold(0.0, f64::max);
            inflight.sample(
                "localreplica_operation_oldest_inflight_seconds",
                &[("operation", name)],
                oldest,
            );
        }
        s += &inflight.render();
        for name in r.counters.keys() {
            s += &format!(
                "# HELP {name} Process lifetime counter.\n# TYPE {name} counter\n{name} {}\n",
                r.counters[name]
            );
        }
        s += "# HELP localreplica_operation_duration_seconds Operation latency including failed operations.\n# TYPE localreplica_operation_duration_seconds histogram\n";
        for (op, v) in &r.operations {
            for (i, b) in BUCKETS.iter().enumerate() {
                s += &format!(
                    "localreplica_operation_duration_seconds_bucket{{operation=\"{op}\",le=\"{b}\"}} {}\n",
                    v.buckets[i]
                );
            }
            s += &format!(
                "localreplica_operation_duration_seconds_bucket{{operation=\"{op}\",le=\"+Inf\"}} {}\nlocalreplica_operation_duration_seconds_sum{{operation=\"{op}\"}} {}\nlocalreplica_operation_duration_seconds_count{{operation=\"{op}\"}} {}\n",
                v.count, v.sum, v.count
            );
        }
        s += "# HELP localreplica_operation_errors_total Failed operations.\n# TYPE localreplica_operation_errors_total counter\n";
        for (op, v) in &r.operations {
            s += &format!(
                "localreplica_operation_errors_total{{operation=\"{op}\"}} {}\n",
                v.errors
            );
        }
    }
    s
}
#[derive(Clone)]
pub struct Exporter {
    pub snapshot: Arc<RwLock<String>>,
    pub last_success: Arc<std::sync::atomic::AtomicU64>,
    pub success: Arc<std::sync::atomic::AtomicBool>,
    role: &'static str,
    start: u64,
}
impl Exporter {
    pub fn new(role: &'static str) -> Self {
        Self {
            snapshot: Default::default(),
            last_success: Default::default(),
            success: Default::default(),
            role,
            start: now(),
        }
    }
    pub fn publish(&self, snapshot: String) {
        if let Ok(mut s) = self.snapshot.write() {
            *s = snapshot;
            self.last_success
                .store(now(), std::sync::atomic::Ordering::Relaxed);
            self.success
                .store(true, std::sync::atomic::Ordering::Relaxed);
        }
    }
    pub fn failed(&self) {
        self.success
            .store(false, std::sync::atomic::Ordering::Relaxed);
        increment("localreplica_metrics_collection_errors_total", 1);
    }
    pub fn render(&self) -> String {
        let mut t = Text::default();
        t.sample(
            "localreplica_build_info",
            &[("role", self.role), ("version", env!("CARGO_PKG_VERSION"))],
            1,
        );
        t.sample("localreplica_process_start_time_seconds", &[], self.start);
        t.sample(
            "localreplica_metrics_collection_success",
            &[],
            u8::from(self.success.load(std::sync::atomic::Ordering::Relaxed)),
        );
        t.sample(
            "localreplica_metrics_last_success_timestamp_seconds",
            &[],
            self.last_success.load(std::sync::atomic::Ordering::Relaxed),
        );
        let mut s = t.render();
        if let Ok(v) = self.snapshot.read() {
            s += &v;
        }
        s += &process_metrics();
        s
    }
    pub async fn serve(self, listener: TcpListener) -> std::io::Result<()> {
        let slots = Arc::new(tokio::sync::Semaphore::new(16));
        loop {
            let (stream, _) = listener.accept().await?;
            let Ok(permit) = slots.clone().try_acquire_owned() else {
                continue;
            };
            let exporter = self.clone();
            tokio::spawn(async move {
                let _permit = permit;
                let _ = tokio::time::timeout(
                    std::time::Duration::from_secs(5),
                    exporter.respond(stream),
                )
                .await;
            });
        }
    }
    async fn respond(&self, mut stream: tokio::net::TcpStream) -> std::io::Result<()> {
        let mut buffer = [0; 4096];
        let mut length = 0;
        loop {
            let n = stream.read(&mut buffer[length..]).await?;
            if n == 0 {
                return Ok(());
            }
            length += n;
            if buffer[..length].windows(4).any(|b| b == b"\r\n\r\n") {
                break;
            }
            if length == buffer.len() {
                return Ok(());
            }
        }
        let metrics = buffer[..length].starts_with(b"GET /metrics HTTP/1.");
        let body = if metrics {
            self.render()
        } else {
            "not found\n".into()
        };
        let status = if metrics { "200 OK" } else { "404 Not Found" };
        stream.write_all(format!("HTTP/1.1 {status}\r\nContent-Type: text/plain; version=0.0.4; charset=utf-8\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).as_bytes()).await
    }
}
