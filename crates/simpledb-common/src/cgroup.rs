//! Locate the process's own cgroup, including a systemd unit or a pod with
//! a shared cgroup namespace. Reading the mount root can count unrelated jobs.
use std::path::{Component, Path, PathBuf};

const ROOT: &str = "/sys/fs/cgroup";

fn directory(membership: &str) -> Option<PathBuf> {
    let suffix = membership.lines().find_map(|s| s.strip_prefix("0::/"))?;
    let path = Path::new(suffix);
    path.components()
        .all(|c| matches!(c, Component::Normal(_)))
        .then(|| Path::new(ROOT).join(path))
}

fn current() -> Option<PathBuf> {
    directory(&std::fs::read_to_string("/proc/self/cgroup").ok()?)
}

fn limits<'a>(dir: &'a Path, name: &'static str) -> impl Iterator<Item = String> + 'a {
    dir.ancestors()
        .take_while(|p| p.starts_with(ROOT))
        .filter_map(move |p| std::fs::read_to_string(p.join(name)).ok())
}

pub(crate) fn memory_limit() -> Option<u64> {
    let dir = current().unwrap_or_else(|| PathBuf::from(ROOT));
    limits(&dir, "memory.max")
        .chain(std::fs::read_to_string("/sys/fs/cgroup/memory/memory.limit_in_bytes").ok())
        .filter_map(|raw| raw.trim().parse::<u64>().ok())
        .filter(|v| ((64 << 20)..(1u64 << 50)).contains(v))
        .min()
}

/// Cumulative CPU time in microseconds and effective quota in cores.
/// The hierarchy root can expose cpu.stat without any cpu.max.
pub fn cpu_usage() -> Option<(u64, f64)> {
    let dir = current()?;
    let stat = std::fs::read_to_string(dir.join("cpu.stat")).ok()?;
    let usage = stat
        .lines()
        .find_map(|l| l.strip_prefix("usage_usec "))?
        .parse()
        .ok()?;
    let mut cpus = std::thread::available_parallelism().ok()?.get() as f64;
    for quota in limits(&dir, "cpu.max") {
        let (limit, period) = quota.trim().split_once(' ')?;
        if limit != "max" {
            let limit: u64 = limit.parse().ok()?;
            let period: u64 = period.parse().ok()?;
            if limit == 0 || period == 0 {
                return None;
            }
            cpus = cpus.min(limit as f64 / period as f64);
        }
    }
    Some((usage, cpus))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolves_private_and_nested_cpu_accounting() {
        assert_eq!(directory("0::/\n"), Some(ROOT.into()));
        assert_eq!(
            directory("8:cpu:/ignored\n0::/user.slice/db.scope\n"),
            Some(Path::new(ROOT).join("user.slice/db.scope"))
        );
        assert!(directory("0::/../../hidden\n").is_none());
        assert!(directory("7:cpu:/legacy\n").is_none());
    }
}
