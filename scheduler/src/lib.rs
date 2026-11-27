use std::sync::Arc;

use dmf_transport::Link;

pub fn rank(links: &[Arc<Link>], bytes: usize) -> Vec<(usize, u64)> {
    let mut candidates = links
        .iter()
        .enumerate()
        .filter_map(|(index, link)| {
            let snapshot = link.snapshot();
            let capacity = snapshot.capacity?;
            Some((
                index,
                snapshot.generation?,
                cost(
                    capacity.free_pages,
                    capacity.total_pages,
                    snapshot.rtt_us?,
                    snapshot.upload_bytes_per_sec?,
                    snapshot.download_bytes_per_sec?,
                    bytes,
                )?,
            ))
        })
        .collect::<Vec<_>>();
    candidates.sort_by(|left, right| left.2.total_cmp(&right.2).then(left.0.cmp(&right.0)));
    candidates
        .into_iter()
        .map(|(index, generation, _)| (index, generation))
        .collect()
}

fn cost(
    free: u64,
    total: u64,
    rtt_us: u64,
    upload: u64,
    download: u64,
    bytes: usize,
) -> Option<f64> {
    if free == 0 || total == 0 || upload == 0 || download == 0 {
        return None;
    }
    let transfer_us = bytes as f64 * 1e6 * (1.0 / upload as f64 + 1.0 / download as f64);
    let pressure = 1.0 - free as f64 / total as f64;
    Some((2.0 * rtt_us as f64 + transfer_us) * (1.0 + pressure))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn considers_headroom_rtt_and_transfer() {
        let baseline = cost(100, 100, 100, 100_000_000, 100_000_000, 4096);
        assert!(cost(10, 100, 100, 100_000_000, 100_000_000, 4096) > baseline);
        assert!(cost(100, 100, 200, 100_000_000, 100_000_000, 4096) > baseline);
        assert!(cost(100, 100, 100, 100_000_000, 1_000_000, 4096) > baseline);
        assert_eq!(cost(0, 100, 1, 1, 1, 4096), None);
    }
}
