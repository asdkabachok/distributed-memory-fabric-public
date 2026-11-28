use std::{sync::Arc, time::Duration};

use dmf_transport::{Link, LinkSnapshot};

#[derive(Default)]
pub struct Latency(Option<Duration>);

impl Latency {
    pub fn observe(&mut self, duration: Duration) {
        let sample = duration.max(Duration::from_nanos(1));
        let estimate = self.0.map_or(sample, |previous| {
            // Weight the latest completed sample at 1/4.
            let nanos = (previous.as_nanos() * 3 + sample.as_nanos()) / 4;
            Duration::new(
                (nanos / 1_000_000_000) as u64,
                (nanos % 1_000_000_000) as u32,
            )
        });
        self.0 = Some(estimate);
    }

    pub fn estimate(&self) -> Option<Duration> {
        self.0
    }
}

/// Choose the remote candidate when the costs are close. Periodic exploration lets
/// a link recover after a transient slowdown. Missing measurements require a sample.
pub fn prefer_remote(remote: Option<Duration>, disk: Option<Duration>, exploration: bool) -> bool {
    match (remote, disk) {
        (Some(remote), Some(disk)) => exploration || remote <= disk.saturating_add(disk / 10),
        _ => true,
    }
}

pub struct Candidate {
    pub index: usize,
    pub generation: u64,
    pub cost_us: f64,
}

pub fn rank(links: &[Arc<Link>], bytes: usize) -> Vec<(usize, u64)> {
    let snapshots = links.iter().map(|link| link.snapshot()).collect::<Vec<_>>();
    rank_snapshots(&snapshots, bytes)
        .into_iter()
        .map(|item| (item.index, item.generation))
        .collect()
}

/// Rank a point-in-time view shared with the caller's capacity and generation checks.
pub fn rank_snapshots(snapshots: &[LinkSnapshot], bytes: usize) -> Vec<Candidate> {
    let mut candidates = snapshots
        .iter()
        .enumerate()
        .filter_map(|(index, snapshot)| {
            let capacity = snapshot.capacity.as_ref()?;
            Some(Candidate {
                index,
                generation: snapshot.generation?,
                cost_us: cost(
                    capacity.free_pages,
                    capacity.total_pages,
                    snapshot.rtt_us?,
                    snapshot.upload_bytes_per_sec?,
                    bytes,
                    snapshot.protocol_version == Some(2),
                )?,
            })
        })
        .collect::<Vec<_>>();
    candidates.sort_by(|left, right| {
        left.cost_us
            .total_cmp(&right.cost_us)
            .then(left.index.cmp(&right.index))
    });
    candidates
}

fn cost(free: u64, total: u64, rtt_us: u64, upload: u64, bytes: usize, batch: bool) -> Option<f64> {
    if free == 0 || total == 0 || upload == 0 {
        return None;
    }
    let pages = bytes.div_ceil(dmf_protocol::PAGE).max(1);
    let trips = if batch {
        pages.div_ceil(dmf_protocol::MAX_BATCH)
    } else {
        pages
    };
    let upload_us = bytes as f64 * 1e6 / upload as f64;
    let pressure = 1.0 - free as f64 / total as f64;
    let fit = (free as f64 / pages as f64).min(1.0);
    Some((rtt_us as f64 * trips as f64 + upload_us) * (1.0 + pressure) / fit)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn considers_headroom_rtt_and_batch_capability() {
        let size = 128 * 1024;
        let baseline = cost(100, 100, 100, 100_000_000, size, true);
        assert!(cost(10, 100, 100, 100_000_000, size, true) > baseline);
        assert!(cost(100, 100, 200, 100_000_000, size, true) > baseline);
        assert!(cost(100, 100, 100, 1_000_000, size, true) > baseline);
        assert!(cost(100, 100, 100, 100_000_000, size, false) > baseline);
        assert_eq!(cost(0, 100, 1, 1, 4096, true), None);
    }

    #[test]
    fn learns_latency_and_explores_slower_tiers() {
        let us = Duration::from_micros;
        let mut remote = Latency::default();
        assert!(prefer_remote(remote.estimate(), Some(us(80)), false));
        remote.observe(us(200));
        remote.observe(us(120));
        assert_eq!(remote.estimate(), Some(us(180)));
        assert!(!prefer_remote(remote.estimate(), Some(us(100)), false));
        assert!(prefer_remote(remote.estimate(), Some(us(100)), true));
        assert!(prefer_remote(Some(us(109)), Some(us(100)), false));
        assert!(!prefer_remote(Some(us(111)), Some(us(100)), false));
    }

    #[test]
    fn ranks_consistent_snapshots_and_preserves_peer_indices() {
        use dmf_transport::Capacity;

        let snapshot = |generation, version, free_pages| LinkSnapshot {
            generation,
            protocol_version: Some(version),
            capacity: Some(Capacity {
                free_pages,
                total_pages: 128,
            }),
            rtt_us: Some(100),
            upload_bytes_per_sec: Some(100_000_000),
            ..LinkSnapshot::default()
        };
        let views = [
            snapshot(Some(2), 1, 64),
            snapshot(None, 2, 128),
            snapshot(Some(3), 2, 64),
            snapshot(Some(1), 2, 0),
        ];
        let rank_keys = |bytes| {
            rank_snapshots(&views, bytes)
                .into_iter()
                .map(|peer| (peer.index, peer.generation))
                .collect::<Vec<_>>()
        };
        // A single page needs one exchange in either version, so the tie is stable.
        assert_eq!(rank_keys(dmf_protocol::PAGE), [(0, 2), (2, 3)]);
        assert_eq!(
            rank_keys(dmf_protocol::MAX_BATCH * dmf_protocol::PAGE),
            [(2, 3), (0, 2)],
        );
    }
}
