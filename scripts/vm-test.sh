#!/usr/bin/env bash
# Build a disposable initramfs and boot a guest. Only the guest activates swap.
set -euo pipefail
umask 077
if (( $# != 2 )); then
    echo "usage: $0 KERNEL EMPTY_OR_NEW_WORK_DIRECTORY" >&2
    exit 2
fi
root=$(cd -- "$(dirname -- "$0")/.." && pwd)
kernel=$(realpath -- "$1")
mkdir -p -- "$2"
work=$(realpath -- "$2")
[[ -z $(ls -A -- "$work") ]] || { echo "work directory must be empty" >&2; exit 2; }
kernel_release=${DMF_KERNEL_RELEASE:-$(uname -r)}
topology=${DMF_PERF_TOPOLOGY:-}
case "$topology" in
    ""|lan|wan) ;;
    *) echo "DMF_PERF_TOPOLOGY must be lan or wan" >&2; exit 2 ;;
esac
wg=${DMF_WG:-$(command -v wg || true)}
[[ -x $wg ]]
dmf=${DMF_BINARY:-}
if [[ -z $dmf ]]; then
    export CARGO_TARGET_DIR="$work/target"
    RUSTFLAGS='-C target-feature=+crt-static' cargo build --locked --release \
        --manifest-path "$root/Cargo.toml" --target x86_64-unknown-linux-gnu
    dmf="$CARGO_TARGET_DIR/x86_64-unknown-linux-gnu/release/dmf"
fi
initrd="$work/initrd"
mkdir -p "$initrd"/{bin,tools,dev,proc,sys,var/run/netns,run,lab,mnt,mods}
install -m 755 "$root/scripts/vm-init.sh" "$initrd/init"
cc -O2 -static "$root/scripts/vm-pressure.c" -o "$initrd/bin/pressure"
copy_bin() {
    local path
    path=$(realpath "$1")
    install -m 755 "$path" "$initrd/tools/$2"
    while read -r library; do
        [[ -n $library ]] && install -D -m 755 "$(realpath "$library")" "$initrd$library"
    done < <(ldd "$path" 2>/dev/null | awk '{ for(i=1;i<=NF;i++) if ($i ~ /^\//) { print $i; break } }')
}
copy_bin "$dmf" dmf
install -m 755 "$(command -v busybox)" "$initrd/bin/busybox"
copy_bin "$(command -v ip)" ip
copy_bin "$(command -v tc)" tc
copy_bin "$wg" wg
ln -s busybox "$initrd/bin/sh"

for module in virtio_blk ext4 nbd zram veth bridge wireguard sch_netem; do
    modprobe --set-version "$kernel_release" --show-depends "$module"
done | awk '$1=="insmod" && !seen[$2]++ { print $2 }' >"$work/modules"
: >"$initrd/mods/load-order"
while read -r module; do
    name=$(basename "$module")
    case "$name" in
        *.zst) name=${name%.zst}; zstd -qdc -- "$module" >"$initrd/mods/$name" ;;
        *.xz) name=${name%.xz}; xz -dc -- "$module" >"$initrd/mods/$name" ;;
        *.gz) name=${name%.gz}; gzip -dc -- "$module" >"$initrd/mods/$name" ;;
        *.ko) cp -- "$module" "$initrd/mods/$name" ;;
        *) exit 2 ;;
    esac
    printf '%s\n' "$name" >>"$initrd/mods/load-order"
done <"$work/modules"
bash "$root/scripts/pki.sh" "$work/pki" a.dmf.test b.dmf.test c.dmf.test d.dmf.test
for node in a b c d; do
    cp -r "$work/pki/$node.dmf.test" "$initrd/lab/$node"
done
# The CA signing key is never copied into the guest.
(cd "$initrd" && find . -print0 | cpio -o --null -H newc --quiet | gzip -1) >"$work/initrd.gz"
truncate -s 256M "$work/scratch.ext4"
mkfs.ext4 -q -F "$work/scratch.ext4"
timeout 300 qemu-system-x86_64 \
    -machine "accel=${DMF_ACCEL:-kvm}" -m 384 -smp 2 -nodefaults -display none -serial stdio -no-reboot \
    -kernel "$kernel" -initrd "$work/initrd.gz" -append "console=ttyS0 quiet panic=-1 dmf_lab=1 zswap.enabled=0 dmf_perf=$topology" \
    -drive "file=$work/scratch.ext4,format=raw,if=virtio,cache=none" | tee "$work/serial.log"
rg -q '^DMF_VM_PASS' "$work/serial.log"
