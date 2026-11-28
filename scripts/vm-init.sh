#!/bin/sh
# PID 1 inside the disposable QEMU guest.
set -eu
umask 077
[ "$$" = 1 ] || exit 1
export PATH=/tools:/bin
busybox mount -t proc proc /proc
busybox grep -qw dmf_lab=1 /proc/cmdline || exit 1
topology=
for arg in $(busybox cat /proc/cmdline); do
    case "$arg" in dmf_perf=*) topology=${arg#*=} ;; esac
done
trap 'code=$?; [ "$code" = 0 ] || { busybox cat /run/a/log; busybox dmesg | busybox tail -25; }; echo "DMF_VM_EXIT=$code"; busybox poweroff -f' EXIT
set -x
busybox --install -s /bin
mount -t sysfs sysfs /sys
mount -t devtmpfs devtmpfs /dev
ulimit -l unlimited
while read -r module; do
    case "$module" in
        nbd.ko) insmod "/mods/$module" nbds_max=2 max_part=0 ;;
        *) insmod "/mods/$module" ;;
    esac
done </mods/load-order
mount /dev/vda /mnt
mount -t cgroup2 none /sys/fs/cgroup

# The root namespace is an IPv4 router between separate Ethernet segments.
/tools/ip link set lo up
for lan in 1 2; do
    /tools/ip link add "br$lan" type bridge mcast_snooping 0
    /tools/ip addr add "192.168.$lan.1/24" dev "br$lan"
    /tools/ip link set "br$lan" up
done
echo 1 >/proc/sys/net/ipv4/ip_forward
node_index=0
for node in a b c d; do
    node_index=$((node_index + 1))
    lan=$(( (node_index - 1) / 2 + 1 ))
    /tools/ip netns add "$node"
    /tools/ip link add "v-$node" type veth peer name eth0 netns "$node"
    /tools/ip link set "v-$node" master "br$lan"
    /tools/ip link set "v-$node" up
    /tools/ip -n "$node" addr add "192.168.$lan.$((node_index + 10))/24" dev eth0
    /tools/ip -n "$node" link set lo up
    /tools/ip -n "$node" link set eth0 up
    /tools/ip -n "$node" route add default via "192.168.$lan.1"
    wg genkey >"/lab/$node/wg.key"
    wg pubkey <"/lab/$node/wg.key" >"/lab/$node/wg.pub"
done
for node in a b c d; do
    case "$node" in a) idx=1 ;; b) idx=2 ;; c) idx=3 ;; d) idx=4 ;; esac
    lan=$(( (idx - 1) / 2 + 1 ))
    /tools/ip -n "$node" link add wg0 type wireguard
    /tools/ip -n "$node" addr add "10.44.0.$idx/24" dev wg0
    /tools/ip netns exec "$node" wg set wg0 listen-port 51820 private-key "/lab/$node/wg.key"
    /tools/ip -n "$node" link set wg0 up
    # Add WAN delay at the tunnel endpoint, without slowing mDNS discovery.
    /tools/ip netns exec "$node" /tools/tc qdisc add dev wg0 root netem delay 5ms
    mkdir -m 700 "/run/$node"
    cfg="/lab/$node/node.toml"
    cat >"$cfg" <<CONF
name = "$node.dmf.test"
listen = "0.0.0.0:7443"
provider_mib = 8
reserve_mib = 64
ca = "/lab/$node/ca.pem"
cert = "/lab/$node/node.pem"
key = "/lab/$node/node.key"
status_socket = "/run/$node/status"
[mdns]
interface = "eth0"
addresses = ["192.168.$lan.$((idx + 10))"]
[peers]
CONF
    peer_idx=0
    for peer in a b c d; do
        peer_idx=$((peer_idx + 1))
        peer_lan=$(( (peer_idx - 1) / 2 + 1 ))
        [ "$peer" != "$node" ] || continue
        if [ "$peer_lan" = "$lan" ]; then
            # No seed, this edge becomes available only through mDNS.
            if [ "$node" != a ] || [ "$topology" != wan ]; then
                echo "\"$peer.dmf.test\" = []" >>"$cfg"
            fi
        else
            /tools/ip netns exec "$node" wg set wg0 peer "$(cat "/lab/$peer/wg.pub")" \
                allowed-ips "10.44.0.$peer_idx/32" endpoint "192.168.$peer_lan.$((peer_idx + 10)):51820"
            if [ "$node" != a ] || [ -z "$topology" ] || { [ "$topology" = wan ] && [ "$peer" = c ]; }; then
                echo "\"$peer.dmf.test\" = [\"10.44.0.$peer_idx:7443\"]" >>"$cfg"
            fi
        fi
    done
    if [ "$node" = a ]; then
        cat >>"$cfg" <<'CONF'
[export]
socket = "/run/a/nbd"
shadow = "/mnt/shadow.dmf"
size_mib = 64
local_mib = 1
CONF
    fi
done
for node in a b c d; do
    /tools/ip netns exec "$node" dmf serve --config "/lab/$node/node.toml" >"/run/$node/log" 2>&1 &
    echo "$!" >"/run/$node/pid"
done
status() { dmf status --socket "/run/$1/status"; }
peers_ready() {
    for node in a b c d; do
        status "$node" >"/run/$node/status.json" 2>/dev/null || return 1
        expected=3
        if [ "$node" = a ] && [ -n "$topology" ]; then expected=1; fi
        [ "$(grep -c '"generation": [0-9]' "/run/$node/status.json")" = "$expected" ] || return 1
    done
}
for i in $(seq 1 50); do
    peers_ready && break
    sleep 1
done
for node in a b c d; do
    echo "STATUS_BEFORE_$node"
    cat "/run/$node/log"
    status "$node"
done
peers_ready
case "$topology" in
    lan) grep -q '192.168.1.12:7443' /run/a/status.json ;;
    wan) grep -q '10.44.0.3:7443' /run/a/status.json ;;
    "")
        grep -q '192.168.1.12:7443' /run/a/status.json
        grep -q '192.168.2.14:7443' /run/c/status.json
        grep -q '10.44.0.3:7443' /run/a/status.json
        grep -q '10.44.0.4:7443' /run/a/status.json
        /tools/ip netns exec a wg show
        echo 'BENCH_LINK_WAN'
        /tools/ip netns exec a dmf bench link --config /lab/a/node.toml --peer c.dmf.test --endpoint 10.44.0.3:7443 --operations 64
        echo 'BENCH_LINK_LAN'
        /tools/ip netns exec a dmf bench link --config /lab/a/node.toml --peer b.dmf.test --endpoint 192.168.1.12:7443 --operations 256
        ;;
    *) exit 2 ;;
esac

dmf attach --socket /run/a/nbd /dev/nbd0 &
attached=$!
for i in $(seq 1 10); do
    [ "$(cat /sys/block/nbd0/size)" = 131072 ] && break
    sleep 1
done
test "$(cat /sys/block/nbd0/size)" = 131072

if [ -n "$topology" ]; then
    # Benchmarks issue identical real NBD I/O on each guest. Swap remains disabled.
    dmf --version
    set +x
    for run in 1 2 3; do
        for block in 4 128; do
            echo "PERF_BEFORE $topology $run $block"
            status a
            echo "PERF_BLOCK $topology $run $block"
            dmf bench block --scratch-device /dev/nbd0 --mib 4 --block-kib "$block"
            echo "PERF_AFTER $topology $run $block"
            status a
            for node in a b c d; do
                printf 'PERF_RAM %s %s %s %s ' "$topology" "$run" "$block" "$node"
                awk '/^VmRSS:/ { rss=$2 } /^VmHWM:/ { hwm=$2 } /^VmLck:/ { locked=$2 }
                    END { if (rss == "" || hwm == "" || locked == "") exit 1
                          printf "%s %s %s\n", rss, hwm, locked }' "/proc/$(cat "/run/$node/pid")/status"
            done
        done
    done
    dmf detach /dev/nbd0
    wait "$attached"
    echo 'DMF_VM_PASS'
    exit 0
fi

echo lz4 >/sys/block/zram0/comp_algorithm
echo 67108864 >/sys/block/zram0/disksize
for block in 4 128; do
    echo "BENCH_NBD_$block"
    dmf bench block --scratch-device /dev/nbd0 --mib 4 --block-kib "$block"
    echo "BENCH_ZRAM_$block"
    dmf bench block --scratch-device /dev/zram0 --mib 4 --block-kib "$block"
    echo "BENCH_GUEST_DISK_$block"
    dmf bench block --file "/mnt/nvme-backed.$block" --mib 4 --block-kib "$block"
done

metric() {
    status a | awk -v key="\"$1\":" '$1 == key { print $2 + 0; found=1 } END { exit !found }'
}
echo '+memory' >/sys/fs/cgroup/cgroup.subtree_control
mkdir /sys/fs/cgroup/pressure
echo 50331648 >/sys/fs/cgroup/pressure/memory.max
echo 67108864 >/sys/fs/cgroup/pressure/memory.swap.max
pressure_test() {
    # These swap commands execute only inside the disposable VM.
    mkswap "$1"
    swapon -p 10 "$1"
    cat /proc/swaps
    sh -c 'echo $$ >/sys/fs/cgroup/pressure/cgroup.procs; exec pressure'
    swapoff "$1"
}

echo 'PRESSURE_WITH_PEERS'
reads_before=$(metric remote_reads)
writes_before=$(metric remote_writes)
pressure_test /dev/nbd0
reads_after=$(metric remote_reads)
writes_after=$(metric remote_writes)
test "$reads_after" -gt "$reads_before"
test "$writes_after" -gt "$writes_before"
echo "VERIFIED_REMOTE_SWAP remote_reads=$((reads_after - reads_before)) remote_writes=$((writes_after - writes_before))"

dd if=/dev/urandom of=/mnt/reference bs=1M count=20
dd if=/mnt/reference of=/dev/nbd0 bs=128K conv=fsync
cat /sys/block/nbd0/queue/max_sectors_kb
for node in b c d; do
    echo "STATUS_AFTER_WRITE_$node"
    status "$node" >/run/provider.json
    cat /run/provider.json
    awk '/"provider":/ { provider=1 } provider && /"free_pages":/ { found=1; used=($2 + 0 < 2048) } END { exit !(found && used) }' /run/provider.json
done
# Stop scheduling the three providers without immediately closing their sockets.
for node in b c d; do kill -STOP "$(cat "/run/$node/pid")"; done
dd if=/dev/nbd0 of=/mnt/readback bs=128K count=160 iflag=direct
cmp /mnt/reference /mnt/readback
echo 'VERIFIED_FAILOVER bytes=20971520'
status a
for node in b c d; do kill -KILL "$(cat "/run/$node/pid")"; done

echo 'PRESSURE_WITHOUT_PEERS'
reads_before=$(metric shadow_reads)
pressure_test /dev/nbd0
reads_after=$(metric shadow_reads)
test "$reads_after" -gt "$reads_before"
echo "VERIFIED_SHADOW_SWAP shadow_reads=$((reads_after - reads_before))"

# B has exited. Drop the stale Unix status socket before starting its new process.
rm /run/b/status
/tools/ip netns exec b dmf serve --config /lab/b/node.toml >/run/b/rejoin.log 2>&1 &
for i in $(seq 1 20); do
    status a > /run/a/rejoin.json
    grep -q '"generation": 2' /run/a/rejoin.json && break
    sleep 1
done
grep -q '"generation": 2' /run/a/rejoin.json
writes_before=$(metric remote_writes)
dd if=/mnt/reference of=/mnt/rejoin-reference bs=128K count=8
dd if=/mnt/rejoin-reference of=/dev/nbd0 bs=128K seek=224 oflag=direct conv=fsync
dd if=/dev/nbd0 of=/mnt/rejoin-readback bs=128K skip=224 count=8 iflag=direct
cmp /mnt/rejoin-reference /mnt/rejoin-readback
writes_after=$(metric remote_writes)
test "$writes_after" -gt "$writes_before"
echo "VERIFIED_REJOIN bytes=1048576 remote_writes=$((writes_after - writes_before))"

dmf detach /dev/nbd0
wait "$attached"

echo 'PRESSURE_ZRAM'
echo 1 >/sys/block/zram0/reset
echo lz4 >/sys/block/zram0/comp_algorithm
echo 67108864 >/sys/block/zram0/disksize
pressure_test /dev/zram0

echo 'PRESSURE_NVME_BACKED_FILE'
dd if=/dev/zero of=/mnt/nvme.swap bs=1M count=64 conv=fsync
pressure_test /mnt/nvme.swap
echo 'DMF_VM_PASS'
