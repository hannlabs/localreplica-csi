#!/bin/sh
export PATH=/usr/bin:/usr/sbin:/bin:/sbin
mount -t proc proc /proc
mount -t sysfs sysfs /sys
mount -t devtmpfs devtmpfs /dev
mkdir -p /run /tmp /work /mnt/localreplica-csi
fail() { echo "LOCALREPLICA_VM_FAIL: $*"; cat /tmp/nbd.log 2>/dev/null; dmesg | tail -20; sync; poweroff -f; }
set -eu
trap 'fail unexpected-exit' EXIT
mount -t ext4 /dev/sda /work
insmod /nbd.ko nbds_max=2 max_part=0
start() {
 localreplica-csi nbd "$1" /dev/nbd0 >/tmp/nbd.log 2>&1 &
 server=$!
 n=0
 until [ -f /sys/block/nbd0/pid ]; do
  kill -0 "$server" || fail exporter-exited
  n=$((n+1)); [ "$n" -lt 60 ] || fail exporter-timeout
  sleep 1
 done
 sleep 1
}
stop() { kill -TERM "$server"; wait "$server" || fail exporter-shutdown; }
if [ -f /work/completed ]; then
 start /work/a
 mount -t ext4 /dev/nbd0 /mnt/localreplica-csi
 [ "$(cat /mnt/localreplica-csi/new-primary)" = 'new primary data' ]
 [ ! -e /mnt/localreplica-csi/unsynced ]
[ ! -e /mnt/localreplica-csi/post-online ]
 umount /mnt/localreplica-csi
 e2fsck -fn /dev/nbd0
 stop
 echo 'LOCALREPLICA_VM_PASS: VM reboot persistence and filesystem check'
 echo 'LOCALREPLICA_VM_REBOOT_PASS'
 trap - EXIT
 sync
 poweroff -f
fi
localreplica-csi init /work/a 67108864
start /work/a
mkfs.ext4 -q -E nodiscard,lazy_itable_init=0,lazy_journal_init=0 /dev/nbd0
mount -t ext4 /dev/nbd0 /mnt/localreplica-csi
mkdir /mnt/localreplica-csi/data
printf 'localreplica-csi original payload\n' >/mnt/localreplica-csi/data/original
ln /mnt/localreplica-csi/data/original /mnt/localreplica-csi/data/hardlink
ln -s original /mnt/localreplica-csi/data/symlink
dd if=/dev/urandom of=/mnt/localreplica-csi/data/random bs=4096 count=64
sha256sum /mnt/localreplica-csi/data/random | cut -d ' ' -f 1 >/work/random.sha256
sync
# Keep a writer alive across three snapshots, without disconnecting NBD or unmounting.
( i=0; while [ ! -e /tmp/stop-writer ]; do
  printf 'record-%s\n' "$i" >>/mnt/localreplica-csi/live
  i=$((i+1)); sync; sleep 0.1
 done ) &
writer=$!
for point in 1 2 3; do
 localreplica-csi online-rolling-begin /work/a >"/work/online-$point.json"
 kill -0 "$writer"
 grep -q ' /mnt/localreplica-csi ' /proc/mounts
 printf 'continued after snapshot %s\n' "$point" >>/mnt/localreplica-csi/live
 sync
 done
[ "$(sha256sum /work/online-1.json | cut -d ' ' -f 1)" = "$(sha256sum /work/online-3.json | cut -d ' ' -f 1)" ]
echo 'LOCALREPLICA_VM_PASS: rolling requests coalesced under continuous mounted writes'
touch /tmp/stop-writer
wait "$writer"
printf 'not in the last online snapshot\n' >/mnt/localreplica-csi/post-online
sync
umount /mnt/localreplica-csi
e2fsck -fn /dev/nbd0
stop
echo 'LOCALREPLICA_VM_PASS: mounted exporter preserved across repeated rolling requests'
echo 'LOCALREPLICA_VM_PASS: NBD export, ext4 format, files, fsck, graceful stop'
localreplica-csi rolling-sync /work/a /work/b
start /work/a
mount -t ext4 /dev/nbd0 /mnt/localreplica-csi
printf 'must roll back\n' >/mnt/localreplica-csi/unsynced
sync
umount /mnt/localreplica-csi
stop
localreplica-csi promote /work/b --ack-fenced
start /work/b
mount -t ext4 /dev/nbd0 /mnt/localreplica-csi
[ "$(cat /mnt/localreplica-csi/data/original)" = 'localreplica-csi original payload' ]
[ "$(cat /mnt/localreplica-csi/data/hardlink)" = 'localreplica-csi original payload' ]
[ "$(cat /mnt/localreplica-csi/data/symlink)" = 'localreplica-csi original payload' ]
[ "$(sha256sum /mnt/localreplica-csi/data/random | cut -d ' ' -f 1)" = "$(cat /work/random.sha256)" ]
[ ! -e /mnt/localreplica-csi/unsynced ]
[ ! -e /mnt/localreplica-csi/post-online ]
printf 'new primary data\n' >/mnt/localreplica-csi/new-primary
sync
umount /mnt/localreplica-csi
e2fsck -fn /dev/nbd0
stop
echo 'LOCALREPLICA_VM_PASS: snapshot replication, follower promotion, checksum and rollback'
localreplica-csi snapshot /work/b
localreplica-csi demote /work/a --discard-uncheckpointed
localreplica-csi sync /work/b /work/a
if localreplica-csi nbd /work/a /dev/nbd0 >/tmp/rejected.log 2>&1; then fail follower-mounted; fi
localreplica-csi demote /work/b --discard-uncheckpointed
localreplica-csi promote /work/a --ack-fenced
start /work/a
mount -t ext4 /dev/nbd0 /mnt/localreplica-csi
[ "$(cat /mnt/localreplica-csi/new-primary)" = 'new primary data' ]
[ ! -e /mnt/localreplica-csi/unsynced ]
[ ! -e /mnt/localreplica-csi/post-online ]
umount /mnt/localreplica-csi
e2fsck -fn /dev/nbd0
stop
echo 'LOCALREPLICA_VM_PASS: reverse replication and recovered ext4 mount'
localreplica-csi expire-history /work/a --ack-discard
localreplica-csi gc /work/a --apply >/work/gc-report.json
echo 'LOCALREPLICA_VM_PASS: unreferenced layer GC before reboot'
touch /work/completed
sync
trap - EXIT
echo 'LOCALREPLICA_VM_ALL_PASS'
poweroff -f
