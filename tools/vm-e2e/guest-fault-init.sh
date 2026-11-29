#!/bin/sh
export PATH=/usr/bin:/usr/sbin:/bin:/sbin
mount -t proc proc /proc
mount -t sysfs sysfs /sys
mount -t devtmpfs devtmpfs /dev
mkdir -p /work /mnt/localreplica-csi
# ext4 journal replay on a power-cut disk happens at mount.
mount -t ext4 /dev/sda /work || poweroff -f
insmod /nbd.ko nbds_max=2 max_part=0
insmod /virtio-rng.ko
insmod /e1000.ko
ip link set lo up
ip link set eth0 up
# Commands arrive only on the private QEMU serial pipe, never over SSH.
/usr/bin/busybox stty -echo
echo LOCALREPLICA_FAULT_READY
while IFS= read -r command; do eval "$command"; done
