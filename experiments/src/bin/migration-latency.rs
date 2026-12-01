//! Experiment 3: client latency while a node is added or removed, split into
//! keys that move and keys that stay where they are.
//!
//! Needs a running cluster (`./scripts/cluster.sh`) and, for `--change add`,
//! an empty node to add (`MRC_NODE_SEQ=1 ./scripts/start-node.sh`):
//!
//! ```text
//! cargo run --release -p experiments --bin migration-latency -- \
//!     --change add --node 127.0.0.1:7101 --out experiments/results
//! ```
//!
//! It writes `--keys` keys through the router, then runs `--clients` clients
//! doing GET/SET (50/50) on random keys at `--rate` requests/s in total. After
//! `--before`, it sends ADDNODE or REMOVENODE to the coordinator and waits for
//! `+OK`, then keeps the load going for `--after`. It reads the coordinator's
//! ring first, so it knows which keys the change moves.
//!
//! Every request's latency goes into an HDR histogram for its phase (before,
//! during, after the change) and its kind of key (moved or not). Requests to a
//! moving key wait while the key is frozen (the router retries -TRYAGAIN), so
//! that is where the change shows up.

use std::fs;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use clap::{Parser, ValueEnum};
use common::{Client, Frame, Ring};
use hdrhistogram::Histogram;
use tokio::time::{Instant, sleep, sleep_until};

#[derive(Parser, Debug)]
#[command(about = "Latency of moved and unmoved keys during add-node or remove-node")]
struct Args {
    /// A router to send the load through.
    #[arg(long, default_value = "127.0.0.1:6379")]
    router: String,

    /// The coordinator to read the ring from and send the change to.
    #[arg(long, default_value = "127.0.0.1:7000")]
    coordinator: String,

    /// Add or remove a node.
    #[arg(long, value_enum)]
    change: Change,

    /// The node to add (started and empty) or remove (a member).
    #[arg(long, value_name = "HOST:PORT")]
    node: String,

    /// How many keys to write first and then use.
    #[arg(long, default_value_t = 100_000)]
    keys: usize,

    /// Bytes per value. Bigger values make the copy, and so the freeze, longer.
    #[arg(long, default_value_t = 100)]
    value_size: usize,

    /// Concurrent clients, one connection each.
    #[arg(long, default_value_t = 16)]
    clients: usize,

    /// Requests per second over all clients.
    #[arg(long, default_value_t = 4000)]
    rate: u32,

    /// Seconds of load before the change starts.
    #[arg(long, default_value_t = 5.0)]
    before: f64,

    /// Seconds of load after the change finished.
    #[arg(long, default_value_t = 5.0)]
    after: f64,

    /// Also write latency-summary.csv and latency-timeline.csv here.
    #[arg(long, value_name = "DIR")]
    out: Option<PathBuf>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum Change {
    Add,
    Remove,
}

/// One request: when it started (µs since the load began), how long it took
/// (µs), whether its key moves, and whether it got a normal reply.
struct Sample {
    start_us: u64,
    latency_us: u64,
    moved: bool,
    ok: bool,
}

type Error = Box<dyn std::error::Error + Send + Sync>;

#[tokio::main]
async fn main() -> Result<(), Error> {
    let args = Args::parse();

    let mut coordinator = Client::connect(&args.coordinator).await?;
    let old = Ring::from_frame(&coordinator.command(["RING"]).await?)?;
    let new = match args.change {
        Change::Add => old.with_node_added(&args.node)?,
        Change::Remove => old.with_node_removed(&args.node)?,
    };
    let keys: Arc<Vec<String>> = Arc::new((0..args.keys).map(|i| format!("lat:{i}")).collect());
    let moved: Arc<Vec<bool>> = Arc::new(keys.iter().map(|k| old.owner(k.as_bytes()) != new.owner(k.as_bytes())).collect());
    let moving = moved.iter().filter(|&&m| m).count();
    println!(
        "ring epoch {} with {} nodes; {} of {} keys move on {:?} {}",
        old.epoch(),
        old.nodes().len(),
        moving,
        keys.len(),
        args.change,
        args.node
    );

    println!("writing {} keys of {} bytes through {}...", keys.len(), args.value_size, args.router);
    preload(&args.router, &keys, args.value_size, args.clients).await?;

    let stop = Arc::new(AtomicBool::new(false));
    let begin = Instant::now();
    let interval = Duration::from_secs_f64(args.clients as f64 / args.rate as f64);
    let mut tasks = Vec::new();
    for id in 0..args.clients {
        let (router, keys, moved, stop) = (args.router.clone(), keys.clone(), moved.clone(), stop.clone());
        let value = "v".repeat(args.value_size);
        tasks.push(tokio::spawn(async move {
            load(id as u64, &router, &keys, &moved, &value, interval, begin, &stop).await
        }));
    }

    sleep(Duration::from_secs_f64(args.before)).await;
    let command = match args.change {
        Change::Add => "ADDNODE",
        Change::Remove => "REMOVENODE",
    };
    println!("{command} {}...", args.node);
    let change_start = begin.elapsed();
    let reply = coordinator.command([command.to_string(), args.node.clone()]).await?;
    let change_end = begin.elapsed();
    println!("  -> {reply:?} after {:.0} ms", (change_end - change_start).as_secs_f64() * 1000.0);
    sleep(Duration::from_secs_f64(args.after)).await;
    stop.store(true, Ordering::Relaxed);

    let mut samples = Vec::new();
    for task in tasks {
        samples.extend(task.await??);
    }
    if !matches!(reply, Frame::Simple(ref ok) if ok == "OK") {
        return Err(format!("{command} failed: {reply:?}").into());
    }

    let (start_us, end_us) = (change_start.as_micros() as u64, change_end.as_micros() as u64);
    let phase = |s: &Sample| match s.start_us {
        t if t < start_us => "before",
        t if t <= end_us => "during",
        _ => "after",
    };

    println!();
    println!("{:>7} {:>8} {:>8} {:>8} {:>8} {:>9} {:>7}", "phase", "keys", "ops", "p50 ms", "p99 ms", "max ms", "errors");
    let mut summary = format!(
        "# {command} {}, {moving} of {} keys moved, change from {:.1} ms to {:.1} ms\nphase,keys,ops,p50_ms,p99_ms,max_ms,errors\n",
        args.node,
        keys.len(),
        start_us as f64 / 1000.0,
        end_us as f64 / 1000.0
    );
    for p in ["before", "during", "after"] {
        for (kind, want_moved) in [("moved", true), ("unmoved", false)] {
            let mut hist = Histogram::<u64>::new_with_bounds(1, 60_000_000, 3)?;
            let mut errors = 0;
            for s in samples.iter().filter(|s| phase(s) == p && s.moved == want_moved) {
                if s.ok {
                    hist.saturating_record(s.latency_us);
                } else {
                    errors += 1;
                }
            }
            let ms = |us: u64| us as f64 / 1000.0;
            let (p50, p99, max) = (ms(hist.value_at_quantile(0.5)), ms(hist.value_at_quantile(0.99)), ms(hist.max()));
            println!("{p:>7} {kind:>8} {:>8} {p50:>8.2} {p99:>8.2} {max:>9.2} {errors:>7}", hist.len());
            summary += &format!("{p},{kind},{},{p50:.3},{p99:.3},{max:.3},{errors}\n", hist.len());
        }
    }

    if let Some(dir) = args.out {
        fs::create_dir_all(&dir)?;
        let mut timeline = String::from("start_ms,latency_ms,moved,ok\n");
        samples.sort_by_key(|s| s.start_us);
        for s in &samples {
            timeline += &format!("{:.3},{:.3},{},{}\n", s.start_us as f64 / 1000.0, s.latency_us as f64 / 1000.0, s.moved as u8, s.ok as u8);
        }
        fs::write(dir.join("latency-summary.csv"), summary)?;
        fs::write(dir.join("latency-timeline.csv"), timeline)?;
        println!("\nWrote {0}/latency-summary.csv and {0}/latency-timeline.csv", dir.display());
    }
    Ok(())
}

/// Writes every key once, split over `clients` connections.
async fn preload(router: &str, keys: &Arc<Vec<String>>, value_size: usize, clients: usize) -> Result<(), Error> {
    let mut tasks = Vec::new();
    for id in 0..clients {
        let (router, keys) = (router.to_string(), keys.clone());
        let value = "v".repeat(value_size);
        tasks.push(tokio::spawn(async move {
            let mut client = Client::connect(&router).await?;
            for key in keys.iter().skip(id).step_by(clients) {
                let reply = client.command(["SET".to_string(), key.clone(), value.clone()]).await?;
                if !matches!(reply, Frame::Simple(_)) {
                    return Err::<(), Error>(format!("SET {key} failed: {reply:?}").into());
                }
            }
            Ok(())
        }));
    }
    for task in tasks {
        task.await??;
    }
    Ok(())
}

/// One client: a GET or SET on a random key every `interval`, until `stop`.
#[allow(clippy::too_many_arguments)]
async fn load(
    id: u64,
    router: &str,
    keys: &[String],
    moved: &[bool],
    value: &str,
    interval: Duration,
    begin: Instant,
    stop: &AtomicBool,
) -> Result<Vec<Sample>, Error> {
    let mut client = Client::connect(router).await?;
    let mut rng = XorShift(0x9E37_79B9_7F4A_7C15 ^ (id + 1).wrapping_mul(0xBF58_476D_1CE4_E5B9));
    let mut samples = Vec::new();
    let mut next = Instant::now();
    while !stop.load(Ordering::Relaxed) {
        let i = (rng.next() % keys.len() as u64) as usize;
        let key = keys[i].clone();
        let started = Instant::now();
        let reply = if rng.next() & 1 == 0 {
            client.command(["GET".to_string(), key]).await?
        } else {
            client.command(["SET".to_string(), key, value.to_string()]).await?
        };
        samples.push(Sample {
            start_us: (started - begin).as_micros() as u64,
            latency_us: started.elapsed().as_micros() as u64,
            moved: moved[i],
            ok: !matches!(reply, Frame::Error(_)),
        });
        // Fixed schedule, so a slow request doesn't lower the offered load.
        next += interval;
        if next > Instant::now() {
            sleep_until(next).await;
        } else {
            next = Instant::now();
        }
    }
    Ok(samples)
}

/// A tiny PRNG: good enough to pick keys, and no extra dependency.
struct XorShift(u64);

impl XorShift {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
}
