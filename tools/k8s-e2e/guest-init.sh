#!/bin/sh
export PATH=/usr/bin:/usr/sbin:/bin:/sbin
mount -t proc proc /proc
mount -t sysfs sysfs /sys
mount -t devtmpfs devtmpfs /dev
mkdir -p /sys/fs/cgroup /run /work /var/lib/kubelet /var/lib/localreplica
mount -t cgroup2 none /sys/fs/cgroup
mount -t ext4 /dev/sda /work || poweroff -f
mount --make-rshared /
mount --bind /work/kubelet /var/lib/kubelet
mount --bind /work/localreplica-csi /var/lib/localreplica
for f in /modules/*.ko; do insmod "$f" || true; done
insmod /nbd.ko nbds_max=64 max_part=0
insmod /virtio-rng.ko
insmod /e1000.ko
ip link set lo up
ip link set eth0 up
ip addr add 10.0.2.15/24 dev eth0
ip route add default via 10.0.2.2
echo '127.0.0.1 localhost localreplica-vm' >/etc/hosts
echo 'nameserver 10.0.2.3' >/etc/resolv.conf
/usr/bin/busybox hostname localreplica-vm
ln -s /work/assets/k3s /usr/bin/k3s
mkdir -p /work/k3s/agent/images
ln -s /work/assets/images.tar /work/k3s/agent/images/test.tar
k3s server --data-dir /work/k3s --node-name localreplica-vm --flannel-backend=none --disable-network-policy --disable=traefik,servicelb,metrics-server,local-storage,coredns --snapshotter=native --pause-image=registry.k8s.io/pause:3.10 --kubelet-arg=cgroup-driver=cgroupfs >/work/k3s.log 2>&1 &
/usr/bin/busybox stty -echo
/usr/bin/busybox stty -F /dev/ttyS1 -echo clocal
(while IFS= read -r command; do eval "$command"; done) </dev/ttyS1 >/dev/ttyS1 2>&1 &
echo LOCALREPLICA_K8S_VM_READY
while IFS= read -r command; do eval "$command"; done
