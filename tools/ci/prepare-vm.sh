#!/usr/bin/env bash
# Ubuntu runner adapter for the same package layout used by local VM tools.
set -euo pipefail
out=$(realpath -m "${1:?output directory required}")
mkdir -p "$out/packages/usr/bin" "$out/downloads"
sudo apt-get update
sudo apt-get install -y --no-install-recommends qemu-system-x86 seabios busybox-static zstd e2fsprogs python3-yaml openssl curl cpio build-essential linux-libc-dev
image=$(apt-cache depends linux-image-generic | awk '/Depends: linux-image-[0-9]/{print $2;exit}')
test -n "$image"
version=${image#linux-image-}
packages=("$image" "linux-modules-$version")
if apt-cache show "linux-modules-extra-$version" >/dev/null 2>&1; then packages+=("linux-modules-extra-$version"); fi
(cd "$out/downloads" && apt-get download "${packages[@]}")
for package in "$out"/downloads/*.deb; do dpkg-deb -x "$package" "$out/packages"; done
if [ ! -e "$out/packages/lib" ]; then ln -s usr/lib "$out/packages/lib"; fi
ln -s /usr/bin/qemu-system-x86_64 "$out/packages/usr/bin/qemu-system-x86_64"
ln -s /usr/bin/busybox "$out/packages/usr/bin/busybox"
mkdir -p "$out/packages/usr/share"
ln -s /usr/share/qemu "$out/packages/usr/share/qemu"
ln -s /usr/share/seabios "$out/packages/usr/share/seabios"
# Verify guest assets, not the hosted runner's running kernel or NBD support.
find "$out/packages/boot" -name 'vmlinuz-*' | grep -q .
find -L "$out/packages/lib/modules" -name 'nbd.ko*' | grep -q .
printf 'Guest kernel: %s\nAcceleration: TCG (no KVM required)\n' "$version"
