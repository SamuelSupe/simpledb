//! Timing for requests which pass through distributed Access admission.
use std::fmt::Write;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::Instant;

const STAGES: [&str; 5] = ["plan", "enter", "execute", "leave", "total"];
const LIMITS_US: [u64; 7] = [100, 500, 1_000, 5_000, 10_000, 100_000, 1_000_000];

#[derive(Default)]
struct DurationHistogram {
    us: AtomicU64,
    bins: [AtomicU64; LIMITS_US.len() + 1],
}

impl DurationHistogram {
    fn observe(&self, us: u64) {
        self.us.fetch_add(us, Relaxed);
        self.bins[LIMITS_US.partition_point(|&limit| limit < us)].fetch_add(1, Relaxed);
    }
}

#[derive(Default)]
pub(crate) struct RequestProfile {
    stages: [DurationHistogram; STAGES.len()],
    denied: AtomicU64,
    slow: AtomicU64,
}

impl RequestProfile {
    fn sample_slow(&self, elapsed_us: u64) -> bool {
        elapsed_us >= 10_000 && self.slow.fetch_add(1, Relaxed).is_multiple_of(64)
    }

    pub fn rejected(&self, start: Instant, entering: Instant) {
        self.denied.fetch_add(1, Relaxed);
        let now = Instant::now();
        let [plan_us, enter_us, total_us] =
            [entering - start, now - entering, now - start].map(|v| v.as_micros() as u64);
        self.stages[0].observe(plan_us);
        self.stages[1].observe(enter_us);
        self.stages[4].observe(total_us);
        if self.sample_slow(total_us) {
            tracing::debug!(
                plan_us,
                enter_us,
                total_us,
                "slow distributed admission rejected"
            );
        }
    }

    pub fn finish(
        &self,
        access: &str,
        start: Instant,
        entering: Instant,
        running: Instant,
        leaving: Instant,
    ) {
        let end = Instant::now();
        let elapsed = [
            entering - start,
            running - entering,
            leaving - running,
            end - leaving,
            end - start,
        ]
        .map(|v| v.as_micros() as u64);
        for (stage, us) in self.stages.iter().zip(elapsed) {
            stage.observe(us);
        }
        if self.sample_slow(elapsed[4]) {
            tracing::debug!(
                access,
                plan_us = elapsed[0],
                enter_us = elapsed[1],
                execute_us = elapsed[2],
                leave_us = elapsed[3],
                total_us = elapsed[4],
                "slow distributed request"
            );
        }
    }

    fn render(&self, text: &mut String, access: &str) {
        let _ = writeln!(
            text,
            "simpledb_dist_request_enter_errors_total{{access=\"{access}\"}} {}",
            self.denied.load(Relaxed)
        );
        let _ = writeln!(
            text,
            "simpledb_dist_request_slow_total{{access=\"{access}\"}} {}",
            self.slow.load(Relaxed)
        );
        for (stage, hist) in STAGES.iter().zip(&self.stages) {
            let mut count = 0;
            for (index, bin) in hist.bins.iter().enumerate() {
                count += bin.load(Relaxed);
                let le = LIMITS_US
                    .get(index)
                    .map_or_else(|| "+Inf".to_owned(), u64::to_string);
                let _ = writeln!(
                    text,
                    "simpledb_dist_request_duration_us_bucket{{access=\"{access}\",stage=\"{stage}\",le=\"{le}\"}} {count}"
                );
            }
            let _ = writeln!(
                text,
                "simpledb_dist_request_duration_us_count{{access=\"{access}\",stage=\"{stage}\"}} {count}"
            );
            let _ = writeln!(
                text,
                "simpledb_dist_request_duration_us_sum{{access=\"{access}\",stage=\"{stage}\"}} {}",
                hist.us.load(Relaxed)
            );
        }
    }
}

#[derive(Default)]
pub(crate) struct RequestProfiles {
    lease: RequestProfile,
    fallback: RequestProfile,
    guarded: RequestProfile,
}

impl RequestProfiles {
    pub fn select(&self, eligible: bool, fast: bool) -> (&'static str, &RequestProfile) {
        match (eligible, fast) {
            (_, true) => ("lease", &self.lease),
            (true, false) => ("fallback", &self.fallback),
            (false, false) => ("guarded", &self.guarded),
        }
    }

    pub fn render(&self, text: &mut String) {
        for (access, profile) in [
            self.select(true, true),
            self.select(true, false),
            self.select(false, false),
        ] {
            profile.render(text, access);
        }
    }
}
