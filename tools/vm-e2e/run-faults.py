#!/usr/bin/env python3
"""Two isolated TCG VMs: network loss, abrupt VM power cut, real guest ENOSPC.
No SSH, host mounts, host devices, or production connections.
"""
import argparse, base64, hashlib, json, os, queue, shlex, socket, subprocess, threading, time
from pathlib import Path

p=argparse.ArgumentParser()
p.add_argument('--packages',type=Path,required=True)
p.add_argument('--binary',type=Path,required=True)
p.add_argument('--output-dir',type=Path,required=True)
a=p.parse_args()
pkg=a.packages.resolve(); binary=a.binary.resolve(); out=a.output_dir.resolve();out.mkdir(exist_ok=False)
checks=[]; machines=[]
def run(cmd): subprocess.run([str(x) for x in cmd],check=True,stdout=subprocess.DEVNULL,stderr=subprocess.PIPE)
certs=out/'certs';certs.mkdir()
run(['openssl','req','-x509','-newkey','rsa:2048','-nodes','-keyout',certs/'ca.key','-out',certs/'ca.pem','-subj','/CN=localreplica-test-ca','-days','2'])
for role in ['server','client']:
 run(['openssl','req','-newkey','rsa:2048','-nodes','-keyout',certs/f'{role}.key','-out',certs/f'{role}.csr','-subj',f'/CN={role}'])
 ext=certs/f'{role}.ext';ext.write_text('basicConstraints=CA:FALSE\nsubjectAltName=DNS:follower\nextendedKeyUsage=serverAuth,clientAuth\n')
 run(['openssl','x509','-req','-in',certs/f'{role}.csr','-CA',certs/'ca.pem','-CAkey',certs/'ca.key','-CAcreateserial','-out',certs/f'{role}.pem','-days','2','-extfile',ext])
run(['python3',Path(__file__).with_name('build-initramfs.py'),'--packages',pkg,'--binary',binary,'--output',out/'initramfs.gz','--init',Path(__file__).with_name('guest-fault-init.sh'),'--extras',certs,'--network'])
# Reserve a host loopback port for a private QEMU Ethernet link.
s=socket.socket();s.bind(('127.0.0.1',0));port=s.getsockname()[1];s.close()
env=os.environ.copy();env['LD_LIBRARY_PATH']=str(pkg/'usr/lib/x86_64-linux-gnu')+':'+env.get('LD_LIBRARY_PATH','')
kernel=next(pkg.glob('boot/vmlinuz-*'))
class VM:
 def __init__(self,name,side,reboot=False):
  self.name=name;self.q=queue.Queue();self.log=(out/f'{name}-{"reboot" if reboot else "boot"}.log').open('w');self.disk=out/f'{name}.raw'
  if not reboot:
   with self.disk.open('xb') as f:f.truncate(192<<20)
   run(['/usr/sbin/mkfs.ext4','-q','-F','-m','0',self.disk])
  self.monitor=out/f'{name}.qmp'
  if self.monitor.exists():self.monitor.unlink()
  cmd=[pkg/'usr/bin/qemu-system-x86_64','-L',pkg/'usr/share/qemu','-accel','tcg','-cpu','max','-m','512','-smp','2','-nodefaults','-display','none','-serial','stdio','-qmp',f'unix:{self.monitor},server=on,wait=off','-no-reboot','-bios',pkg/'usr/share/seabios/bios.bin','-kernel',kernel,'-initrd',out/'initramfs.gz','-append','console=ttyS0 rdinit=/init panic=-1 quiet random.trust_cpu=on','-drive',f'file={self.disk},format=raw,if=ide,cache=none','-netdev',f'socket,id=link,{side}=127.0.0.1:{port}','-device','virtio-rng-pci','-device','e1000,netdev=link,id=nic,romfile=,mac=52:54:00:00:00:'+('01' if name=='primary' else '02')]
  self.p=subprocess.Popen([str(x) for x in cmd],env=env,stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True,bufsize=1)
  machines.append(self)
  def reader():
   for line in self.p.stdout:self.log.write(line);self.log.flush();self.q.put(line)
  threading.Thread(target=reader,daemon=True).start()
 def wait(self,marker,timeout=180):
  deadline=time.monotonic()+timeout;lines=[]
  while time.monotonic()<deadline:
   try:line=self.q.get(timeout=1)
   except queue.Empty:
    if self.p.poll() is not None:raise RuntimeError(f'{self.name} exited; see log')
    continue
   lines.append(line)
   if (line.startswith(marker+':') if marker.startswith('DONE_') else marker in line):return ''.join(lines)
  raise TimeoutError(f'{self.name}: {marker}; see log')
 def command(self,script,timeout=180):
  token='DONE_'+str(time.monotonic_ns())
  with (out/'commands.jsonl').open('a') as audit: audit.write(json.dumps({'vm':self.name,'token':token,'script':script})+'\n')
  encoded=base64.b64encode(('set -eu\n'+script+'\n').encode()).decode()
  self.p.stdin.write(f'echo {encoded} | base64 -d | sh; printf "{token}:%s\\n" "$?"\n');self.p.stdin.flush()
  result=self.wait(token,timeout)
  if token+':0' not in result:raise RuntimeError(f'{self.name} command failed:\n{result}')
  return result
 def qmp(self,execute,arguments=None):
  with socket.socket(socket.AF_UNIX) as sock:
   sock.connect(str(self.monitor));f=sock.makefile('rwb',buffering=0);f.readline()
   for request in [{'execute':'qmp_capabilities'},{'execute':execute,'arguments':arguments or {}}]:
    f.write(json.dumps(request).encode()+b'\n')
    while True:
     reply=json.loads(f.readline())
     if 'error' in reply:raise RuntimeError(reply)
     if 'return' in reply:break
 def cut(self):
  self.p.kill();self.p.wait(timeout=15)

def passed(label):checks.append(label);print('PASS:',label,flush=True)
def start(v,path):
 v.command(f'localreplica-csi nbd {path} /dev/nbd0 >/tmp/nbd.log 2>&1 & echo $! >/tmp/exporter.pid\nfor i in $(seq 1 60); do [ -f /sys/block/nbd0/pid ] && exit 0; sleep 1; done; cat /tmp/nbd.log; exit 1')
def receiver(v):v.command('localreplica-csi receive-once /work/follower 0.0.0.0:7443 '+volume_id+' /etc/server.pem /etc/server.key /etc/ca.pem >/tmp/receive.log 2>&1 & echo $! >/tmp/receive.pid\nsleep 1')
push='localreplica-csi online-network-push /work/primary 10.42.0.2:7443 follower /etc/client.pem /etc/client.key /etc/ca.pem'
try:
 primary=VM('primary','listen');primary.wait('LOCALREPLICA_FAULT_READY')
 follower=VM('follower','connect');follower.wait('LOCALREPLICA_FAULT_READY')
 primary.command('ip addr add 10.42.0.1/24 dev eth0')
 follower.command('ip addr add 10.42.0.2/24 dev eth0')
 primary.command('localreplica-csi init /work/primary 67108864');start(primary,'/work/primary')
 primary.command('mkfs.ext4 -q -E nodiscard,lazy_itable_init=0,lazy_journal_init=0 /dev/nbd0\nmount /dev/nbd0 /mnt/localreplica-csi\necho baseline >/mnt/localreplica-csi/committed\ndd if=/dev/urandom of=/mnt/localreplica-csi/payload bs=65536 count=64\nsync\nsha256sum /mnt/localreplica-csi/payload | cut -d " " -f 1 >/work/expected.sha\nlocalreplica-csi online-rolling-begin /work/primary >/work/checkpoint.json')
 volume_id=json.loads(primary.command('cat /work/checkpoint.json').split('DONE_')[0])['checkpoint']['volume_id']
 receiver(follower);primary.command(push)
 passed('two VMs: mounted primary replicated over mutually authenticated TCP/TLS')
 primary.command('echo checkpoint-two >/mnt/localreplica-csi/committed\ndd if=/dev/urandom of=/mnt/localreplica-csi/payload bs=65536 count=128\nsync\nsha256sum /mnt/localreplica-csi/payload | cut -d " " -f 1 >/work/expected.sha\nlocalreplica-csi online-rolling-begin /work/primary >/work/checkpoint.json')
 receiver(follower)
 # Start send and disconnect the virtual cable as soon as partial staging appears.
 primary.command(push+' >/tmp/send.log 2>&1 & echo $! >/tmp/send.pid')
 follower.command('for i in $(seq 1 300); do for f in /work/follower/*.partial.progress; do [ -f "$f" ] && exit 0; done; sleep 0.02; done; exit 1')
 follower.qmp('set_link',{'name':'nic','up':False})
 primary.command('echo after-disconnect >/mnt/localreplica-csi/unsynced; sync\n[ -f /work/primary/pins/internal-rolling.json ]')
 follower.command('kill -9 $(cat /tmp/receive.pid) || true')
 primary.command('kill -9 $(cat /tmp/send.pid) || true')
 follower.qmp('set_link',{'name':'nic','up':True});receiver(follower);primary.command(push)
 passed('virtual cable disconnect during partial transfer; primary kept writing; reconnect resumed')
 # Next recovery point will fail on a genuinely full follower filesystem.
 primary.command('dd if=/dev/urandom of=/mnt/localreplica-csi/payload bs=65536 count=160\nsync\nsha256sum /mnt/localreplica-csi/payload | cut -d " " -f 1 >/work/expected.sha\nlocalreplica-csi online-rolling-begin /work/primary >/work/checkpoint.json')
 follower.command('sha256sum /work/follower/state.json >/work/old-state.sha\ndd if=/dev/zero of=/work/fill bs=65536 >/tmp/fill.log 2>&1 && exit 1\ngrep -q "No space left" /tmp/fill.log\n/usr/bin/busybox truncate -s "$(( $(wc -c < /work/fill) - 1048576 ))" /work/fill\nsync')
 receiver(follower)
 primary.command('if '+push+' >/tmp/full-send.log 2>&1; then exit 1; fi\n[ -f /work/primary/pins/internal-rolling.json ]',timeout=90)
 follower.command('grep -q "No space left" /tmp/receive.log\nfor f in /work/follower/*.partial; do [ ! -s "$f" ] || exit 1; done\nsha256sum -c /work/old-state.sha\nrm /work/fill\nsync')
 receiver(follower);primary.command(push)
 passed('real ext4 low-space preflight rejected receive before payload allocation, retained previous state and source pin; retry after freeing space')
 # VM process SIGKILL with both filesystems mounted: no guest shutdown or sync here.
 expected=primary.command('cat /work/expected.sha').splitlines()[0].strip()
 primary.command('(while true; do echo volatile >>/mnt/localreplica-csi/volatile; done) >/tmp/writer.log 2>&1 &')
 primary.cut()
 passed('abrupt VM power removal: QEMU SIGKILL while exporter and ext4 writer active')
 # Follower's QEMU socket backend reconnects only by restarting it too.
 follower.cut()
 primary=VM('primary','listen',reboot=True);primary.wait('LOCALREPLICA_FAULT_READY')
 follower=VM('follower','connect',reboot=True);follower.wait('LOCALREPLICA_FAULT_READY')
 start(primary,'/work/primary')
 primary.command('e2fsck -p /dev/nbd0 || [ "$?" -eq 1 ]\nmount /dev/nbd0 /mnt/localreplica-csi\n[ "$(sha256sum /mnt/localreplica-csi/payload | cut -d " " -f 1)" = "'+expected+'" ]\numount /mnt/localreplica-csi\ne2fsck -fn /dev/nbd0')
 passed('power-cut primary reboot: journal recovery, committed payload checksum, clean fsck')
 # Old primary is physically stopped before manual follower promotion.
 primary.cut()
 follower.command('localreplica-csi promote /work/follower --ack-fenced');start(follower,'/work/follower')
 follower.command('e2fsck -p /dev/nbd0 || [ "$?" -eq 1 ]\nmount /dev/nbd0 /mnt/localreplica-csi\n[ "$(sha256sum /mnt/localreplica-csi/payload | cut -d " " -f 1)" = "'+expected+'" ]\numount /mnt/localreplica-csi\ne2fsck -fn /dev/nbd0')
 passed('power-cut follower reboot and fenced promotion: payload checksum and clean filesystem')
 # A separate raw primary exercises source ENOSPC without corrupting a mounted guest FS.
 follower.command('kill -TERM $(cat /tmp/exporter.pid)\nfor i in $(seq 1 60); do [ ! -f /sys/block/nbd0/pid ] && exit 0; sleep 1; done; exit 1')
 follower.command('localreplica-csi init /work/fullsource 16777216\nlocalreplica-csi write /work/fullsource 0 31 512\nlocalreplica-csi rolling-begin /work/fullsource >/work/fullsource-checkpoint.json\nlocalreplica-csi read /work/fullsource 0 1024 >/work/sealed.json\nlocalreplica-csi write /work/fullsource 512 99 512')
 start(follower,'/work/fullsource')
 follower.command('dd if=/dev/zero of=/work/source-fill bs=65536 >/tmp/source-fill.log 2>&1 && exit 1\ngrep -q "No space left" /tmp/source-fill.log\nif dd if=/dev/urandom of=/dev/nbd0 bs=65536 count=4 seek=32 conv=fsync >/tmp/source-write.log 2>&1; then exit 1; fi\ncat /tmp/source-write.log\nfor i in $(seq 1 60); do [ ! -f /sys/block/nbd0/pid ] && break; sleep 1; done\n[ ! -f /sys/block/nbd0/pid ]\n[ "$(cat /work/fullsource/io-health)" = 1 ]\n[ -f /work/fullsource/pins/internal-rolling.json ]\ncat /tmp/nbd.log\nif grep -q "panicked\\|assertion failed" /tmp/nbd.log; then exit 1; fi\nif localreplica-csi status /work/fullsource; then exit 1; fi\nrm /work/source-fill\nsync')
 passed('source ext4 ENOSPC: NBD returned error and stopped; durable failure marker blocked reopen; transfer pin retained')
 follower.command('localreplica-csi recover /work/fullsource --discard-active\nlocalreplica-csi read /work/fullsource 0 1024 >/work/recovered.json\n[ "$(sha256sum /work/sealed.json | cut -d " " -f 1)" = "$(sha256sum /work/recovered.json | cut -d " " -f 1)" ]\nlocalreplica-csi rolling-sync /work/fullsource /work/recovered-copy\nlocalreplica-csi promote /work/fullsource --ack-fenced')
 start(follower,'/work/fullsource')
 follower.command('dd if=/dev/urandom of=/dev/nbd0 bs=512 count=1 seek=4096 conv=fsync\nkill -TERM $(cat /tmp/exporter.pid)\nfor i in $(seq 1 60); do [ ! -f /sys/block/nbd0/pid ] && exit 0; sleep 1; done; exit 1')
 passed('source ENOSPC recovery: explicit rollback retained sealed data, discarded uncertain writes, completed pin transfer and resumed durable NBD writes')
 status='passed'
except BaseException as exc:
 status='failed';print(str(exc),flush=True)
 for vm in machines:
  if vm.p.poll() is None:
   try: print(vm.command('cat /tmp/receive.log /tmp/nbd.log 2>/dev/null || true; ip addr; dmesg | tail -15; true',timeout=10),flush=True)
   except Exception: pass
 raise
finally:
 for vm in machines:
  if vm.p.poll() is None:vm.cut()
 report={'status':locals().get('status','failed'),'checks':checks,'binary_sha256':hashlib.sha256(binary.read_bytes()).hexdigest(),'scope':'two local TCG VMs; actual virtual Ethernet disconnect; guest ext4 ENOSPC; SIGKILL QEMU without guest shutdown. Does not emulate host power loss or physical drive cache failure.'}
 (out/'report.json').write_text(json.dumps(report,indent=2)+'\n')
