#!/usr/bin/env bash
# Run release binaries serially on the same disposable KVM fixture.
set -euo pipefail
if (( $# != 4 )); then
    echo "usage: $0 KERNEL NEW_WORK_DIRECTORY BASELINE_DMF CANDIDATE_DMF" >&2
    exit 2
fi
root=$(cd -- "$(dirname -- "$0")/.." && pwd)
kernel=$(realpath -- "$1")
mkdir -p -- "$2"
work=$(realpath -- "$2")
[[ -z $(ls -A -- "$work") ]] || { echo "work directory must be empty" >&2; exit 2; }
baseline=$(realpath -- "$3")
candidate=$(realpath -- "$4")
{
    printf 'Baseline: '; "$baseline" --version
    printf 'Candidate: '; "$candidate" --version
    printf 'Host kernel: '; uname -r
    printf 'Guest kernel image SHA256: '; sha256sum "$kernel" | cut -d' ' -f1
    printf 'Baseline binary SHA256: '; sha256sum "$baseline" | cut -d' ' -f1
    printf 'Candidate binary SHA256: '; sha256sum "$candidate" | cut -d' ' -f1
    printf 'Acceleration: %s\n' "${DMF_ACCEL:-kvm}"
    qemu-system-x86_64 --version | sed -n '1p'
    awk -F': ' '/^model name/ && !seen++ { print "Host CPU: " $2 }' /proc/cpuinfo
    findmnt -T "$work" -o SOURCE,FSTYPE
} >"$work/stand.txt"
run() {
    DMF_BINARY="$1" DMF_PERF_TOPOLOGY="$2" bash "$root/scripts/vm-test.sh" "$kernel" "$work/$3-$2" >"$work/$3-$2.console" 2>&1
}
# Alternate which version runs first between the two network scenarios.
run "$baseline" lan baseline
run "$candidate" lan candidate
run "$candidate" wan candidate
run "$baseline" wan baseline
python3 "$root/scripts/perf-report.py" "$work"
