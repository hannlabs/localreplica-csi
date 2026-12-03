#!/usr/bin/env python3
"""Real k3s, CSI sidecars and NBD only inside a disposable QEMU guest."""
import argparse,base64,json,os,queue,re,shutil,subprocess,threading,time,hashlib
from pathlib import Path
import yaml
p=argparse.ArgumentParser();p.add_argument('--packages',type=Path,required=True);p.add_argument('--binary',type=Path,required=True);p.add_argument('--k3s',type=Path,required=True);p.add_argument('--images',type=Path,required=True);p.add_argument('--output-dir',type=Path,required=True);p.add_argument('--prepare-only',action='store_true');p.add_argument('--mounted-restart',action='store_true');p.add_argument('--high-offset-check',action='store_true',help='requires PVC > 2 GiB; verify sparse file data beyond 2 GiB after remount');p.add_argument('--pvc-size',default='64Mi');p.add_argument('--pod-network',action='store_true');p.add_argument('--controller-node');p.add_argument('--node-name',default='localreplica-vm');p.add_argument('--node-ip',default='10.0.2.15');p.add_argument('--server-ip',default='127.0.0.1');p.add_argument('--role',choices=['server','agent'],default='server');p.add_argument('--token-file',type=Path);p.add_argument('--tls-directory',type=Path);a=p.parse_args()
pkg=a.packages.resolve();out=a.output_dir.resolve();out.mkdir(exist_ok=False);binary=a.binary.resolve();repo=Path(__file__).resolve().parents[2]
def run(args):subprocess.run([str(x) for x in args],check=True)
seed=out/'seed';assets=seed/'assets';assets.mkdir(parents=True)
for d in ['kubelet','localreplica-csi']:(seed/d).mkdir()
shutil.copyfile(a.k3s,assets/'k3s');(assets/'k3s').chmod(0o755);shutil.copyfile(a.images,assets/'images.tar')
(assets/'crd.json').write_bytes(subprocess.check_output([str(binary),'crd']))
items=list(yaml.safe_load_all((repo/'deploy/install.yaml').read_text()))
for item in items:
 if item['kind'] in ('Deployment','DaemonSet'):
  spec=item['spec']['template']['spec'];spec['hostNetwork']=True;spec['dnsPolicy']='Default';spec['tolerations']=[{'operator':'Exists'}]
  for c in spec['containers']:c.setdefault('env',[]).extend([{'name':'KUBERNETES_SERVICE_HOST','value':a.server_ip},{'name':'KUBERNETES_SERVICE_PORT','value':'6443'}])
if a.tls_directory:
 tls_data={f.name:base64.b64encode(f.read_bytes()).decode() for f in a.tls_directory.iterdir() if f.is_file() and f.name!='ca.key'}
 items.insert(1,{'apiVersion':'v1','kind':'Secret','metadata':{'name':'localreplica-node-tls','namespace':'localreplica-system'},'type':'Opaque','data':tls_data})
 for item in items:
  if item['kind'] in ('Deployment','DaemonSet'):
   spec=item['spec']['template']['spec'];spec['volumes'].append({'name':'tls','secret':{'secretName':'localreplica-node-tls','defaultMode':256}})
   driver=spec['containers'][0];driver['env'].append({'name':'LOCALREPLICA_TLS_DIR','value':'/certs'});driver['volumeMounts'].append({'name':'tls','mountPath':'/certs','readOnly':True})
  if item['kind']=='StorageClass':item['parameters']={'replicas':'2','replicaIntervalSeconds':'5'}
if not a.tls_directory:
 for item in items:
  if item['kind']=='StorageClass':item['parameters']={'replicas':'1'}
if a.controller_node:
 for item in items:
  if item['kind']=='Deployment':item['spec']['template']['spec']['nodeSelector']={'kubernetes.io/hostname':a.controller_node}
if a.token_file:shutil.copyfile(a.token_file,assets/'join-token')
(assets/'install.json').write_text(json.dumps({'apiVersion':'v1','kind':'List','items':items}))
mods=out/'extras';mods.mkdir()
module_files={f.name.removesuffix('.zst').removesuffix('.xz').removesuffix('.gz').removesuffix('.ko').replace('-','_'):f for f in pkg.glob('lib/modules/*/kernel/**/*.ko*')}
ordered=[];cache={}
def module(name):
 name=name.replace('-','_')
 if name in ordered or name not in module_files:return
 path=module_files[name]
 if path.suffix=='.zst':raw=subprocess.check_output(['zstd','-dc',str(path)])
 elif path.suffix=='.xz':
  import lzma
  raw=lzma.decompress(path.read_bytes())
 elif path.suffix=='.gz':
  import gzip
  raw=gzip.decompress(path.read_bytes())
 else:raw=path.read_bytes()
 cache[name]=raw
 entries=[v for v in raw.split(b'\0') if v.startswith(b'depends=')]
 for entry in entries:
  for dep in entry[8:].decode().split(','):
   if dep:module(dep)
 ordered.append(name)
for name in ['nf_tables','nft_compat','nft_chain_nat','nft_counter','nft_masq','nft_reject','nft_reject_ipv4','nft_reject_ipv6','br_netfilter','ip_tables','iptable_filter','iptable_nat','iptable_mangle','nf_conntrack','overlay','veth','vxlan','xt_nat','xt_conntrack','xt_MASQUERADE','xt_addrtype','xt_mark','xt_comment','xt_tcpudp','xt_multiport','xt_statistic','xt_REJECT']:module(name)
for i,name in enumerate(ordered):(mods/f'{i:03}-{name}.ko').write_bytes(cache[name])
# Extra modules are bundled through builder's extras; move them in guest init.
init=out/'guest-init.sh'
guest=(Path(__file__).with_name('guest-init.sh')).read_text().replace('for f in /modules/*.ko','for f in /etc/*.ko')
guest=guest.replace('localreplica-vm',a.node_name).replace('10.0.2.15',a.node_ip)
if a.pod_network:guest=guest.replace('--flannel-backend=none','--flannel-backend=vxlan')
if a.node_ip!='10.0.2.15':guest=guest.replace('ip route add default via 10.0.2.2','')
if a.token_file:
 guest=guest.replace('k3s server --data-dir',f'k3s server --token-file /work/assets/join-token --node-ip {a.node_ip} --advertise-address {a.node_ip} --tls-san {a.server_ip} --data-dir')
if a.role=='agent':
 lines=guest.splitlines();lines=[f'k3s agent --server https://{a.server_ip}:6443 --token-file /work/assets/join-token --data-dir /work/k3s --node-name {a.node_name} --node-ip {a.node_ip} --snapshotter=native --pause-image=registry.k8s.io/pause:3.10 --kubelet-arg=cgroup-driver=cgroupfs >/work/k3s.log 2>&1 &' if line.startswith('k3s server ') else line for line in lines];guest='\n'.join(lines)+'\n'
if a.pod_network:guest=guest.replace('k3s server ','k3s server --flannel-iface=eth0 ').replace('k3s agent ','k3s agent --flannel-iface=eth0 ')
init.write_text(guest)
run(['python3',repo/'tools/vm-e2e/build-initramfs.py','--packages',pkg,'--binary',binary,'--output',out/'initramfs.gz','--network','--extras',mods,'--init',init])
disk=out/'disk.raw'
with disk.open('xb') as f:f.truncate(8<<30)
# A real ext4 guest root is required for runc pivot_root; initramfs is only bootstrap.
work=seed/'work';work.mkdir()
for name in ['assets','kubelet','localreplica-csi']:shutil.move(str(seed/name),str(work/name))
shutil.copytree(out/'initramfs-root',seed,dirs_exist_ok=True,symlinks=True)
(seed/'init').write_text(init.read_text().replace('mount -t ext4 /dev/sda /work || poweroff -f',''))
(seed/'init').chmod(0o755)
run(['/usr/sbin/mkfs.ext4','-q','-F','-m','0','-d',seed,disk])
(out/'boot').mkdir()
bootstrap=out/'bootstrap.sh'
bootstrap.write_text("#!/bin/sh\nexport PATH=/usr/bin:/bin:/usr/sbin:/sbin\nmount -t proc proc /proc\nmount -t sysfs sysfs /sys\nmount -t devtmpfs devtmpfs /dev\nmkdir /newroot\nmount -t ext4 /dev/sda /newroot || poweroff -f\nmount --move /proc /newroot/proc\nmount --move /sys /newroot/sys\nmount --move /dev /newroot/dev\nexec /usr/bin/busybox switch_root /newroot /init\n")
run(['python3',repo/'tools/vm-e2e/build-initramfs.py','--packages',pkg,'--binary',binary,'--output',out/'boot/initramfs.gz','--init',bootstrap])
if a.prepare_only:
 print('PREPARED',out,flush=True);raise SystemExit(0)
env=os.environ.copy();env['LD_LIBRARY_PATH']=str(pkg/'usr/lib/x86_64-linux-gnu')+':'+env.get('LD_LIBRARY_PATH','')
cmd=[pkg/'usr/bin/qemu-system-x86_64','-L',pkg/'usr/share/qemu','-accel','tcg','-cpu','max','-m','4096','-smp','4','-nodefaults','-display','none','-serial','stdio','-serial',f'unix:{out}/diagnostic.sock,server=on,wait=off','-no-reboot','-bios',pkg/'usr/share/seabios/bios.bin','-kernel',next(pkg.glob('boot/vmlinuz-*')),'-initrd',out/'boot/initramfs.gz','-append','console=ttyS0 rdinit=/init panic=-1 quiet random.trust_cpu=on','-drive',f'file={disk},format=raw,if=ide,cache=none','-device','virtio-rng-pci','-netdev','user,id=n','-device','e1000,netdev=n,romfile=']
process=subprocess.Popen([str(x) for x in cmd],env=env,stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True,bufsize=1);lines=queue.Queue();log=(out/'serial.log').open('w');checks=[]
def reader():
 for line in process.stdout:log.write(line);log.flush();lines.put(line)
threading.Thread(target=reader,daemon=True).start()
def wait(marker,timeout):
 deadline=time.monotonic()+timeout;result=[]
 while time.monotonic()<deadline:
  try:line=lines.get(timeout=1)
  except queue.Empty:
   if process.poll() is not None:raise RuntimeError('VM exited')
   continue
  result.append(line)
  if line.startswith(marker):return ''.join(result)
 raise TimeoutError(marker)
def command(script,timeout=600):
 token='DONE_'+str(time.monotonic_ns());encoded=base64.b64encode(('set -eu\n'+script+'\n').encode()).decode()
 with (out/'commands.jsonl').open('a') as f:f.write(json.dumps({'token':token,'script':script})+'\n')
 process.stdin.write(f'echo {encoded} | base64 -d | sh; printf "{token}:%s\\n" "$?"\n');process.stdin.flush()
 result=wait(token,timeout)
 if token+':0' not in result:raise RuntimeError(result)
 return result
def passed(s):checks.append(s);print('PASS:',s,flush=True)
def apply(obj):
 data=base64.b64encode(json.dumps(obj).encode()).decode();command(f'echo {data} | base64 -d | k3s kubectl apply -f -')
def pod(name,script,readonly=False,claim='test'):return {'apiVersion':'v1','kind':'Pod','metadata':{'name':name},'spec':{'hostNetwork':True,'dnsPolicy':'Default','tolerations':[{'operator':'Exists'}],'restartPolicy':'Never','containers':[{'name':'app','image':'localreplica-csi:e2e','imagePullPolicy':'Never','command':['/bin/sh','-ec',script],'volumeMounts':[{'name':'data','mountPath':'/data','readOnly':readonly}]}],'volumes':[{'name':'data','persistentVolumeClaim':{'claimName':claim,'readOnly':readonly}}]}}
try:
 wait('LOCALREPLICA_K8S_VM_READY',180)
 command('for i in $(seq 1 600); do k3s kubectl get --raw=/readyz >/dev/null 2>&1 && exit 0; sleep 2; done; tail -60 /work/k3s.log; exit 1',1500)
 passed('k3s API running only inside isolated VM')
 command('k3s kubectl apply -f /work/assets/crd.json\nk3s kubectl wait --for=condition=Established crd/localreplicavolumes.storage.localreplica.hann.in --timeout=120s\nk3s kubectl apply -f /work/assets/install.json')
 command('k3s kubectl -n localreplica-system rollout status deployment/localreplica-controller --timeout=600s\nk3s kubectl -n localreplica-system rollout status daemonset/localreplica-node --timeout=600s',1300)
 passed('real controller and node DaemonSet with official CSI sidecars ready')
 apply({'apiVersion':'v1','kind':'PersistentVolumeClaim','metadata':{'name':'test'},'spec':{'accessModes':['ReadWriteOnce'],'storageClassName':'localreplica-csi','resources':{'requests':{'storage':a.pvc_size}}}})
 high_write='dd if=/dev/urandom of=/data/high bs=4096 count=1 seek=524288; tail -c 4096 /data/high | sha256sum >/data/high.hash; sync; ' if a.high_offset_check else ''
 high_read='tail -c 4096 /data/high | sha256sum >/data/high.actual; test "$(cat /data/high.hash)" = "$(cat /data/high.actual)"; ' if a.high_offset_check else ''
 apply(pod('writer',high_write+'echo localreplica-persistent-data >/data/value; dd if=/dev/urandom of=/data/random bs=4096 count=16; sha256sum /data/random >/data/hash; sync; sleep 3600'))
 command('k3s kubectl wait --for=condition=Ready pod/writer --timeout=600s\nk3s kubectl exec writer -- sh -ec "test -s /data/hash; cat /data/value; sha256sum -c /data/hash"',700)
 passed('PVC dynamically provisioned, NBD ext4 staged and published; Pod wrote and verified data')
 command('volume=$(k3s kubectl -n localreplica-system get localreplicavolumes -o jsonpath="{.items[0].metadata.name}")\nif k3s kubectl -n localreplica-system patch localreplicavolumes "$volume" --type=merge -p \'{"spec":{"node_id":"other-node"}}\'; then exit 1; fi')
 passed('CRD admission rejects unsafe node placement changes')
 # The isolated single-node K3s guest has no CNI. Its kubelet can leave the old
 # host-networked controller pod stuck in Terminating during a Deployment
 # rollout, so delete that pod explicitly and let the Deployment recreate it.
 command('k3s kubectl -n localreplica-system delete pod -l app=localreplica-controller --grace-period=0 --force --wait=true\nk3s kubectl -n localreplica-system rollout status deployment/localreplica-controller --timeout=180s\nk3s kubectl exec writer -- sha256sum -c /data/hash',300)
 passed('controller restarted without interrupting mounted volume data')

 if a.mounted_restart:
  command('k3s kubectl -n localreplica-system rollout restart daemonset/localreplica-node\nk3s kubectl -n localreplica-system rollout status daemonset/localreplica-node --timeout=600s',700)
  command('for i in $(seq 1 120); do phase=$(k3s kubectl -n localreplica-system get localreplicavolumes -o jsonpath="{.items[0].status.phase}"); [ "$phase" = NeedsRemount ] && exit 0; sleep 2; done; exit 1',300)
  passed('mounted agent restart detected stale NBD and reported NeedsRemount instead of claiming healthy I/O')
 command('k3s kubectl delete pod writer --wait=true --timeout=180s',240)
 command('for i in $(seq 1 120); do phase=$(k3s kubectl -n localreplica-system get localreplicavolumes -o jsonpath="{.items[0].status.phase}"); [ "$phase" = Detached ] && break; sleep 2; done\n[ "$phase" = Detached ]\nk3s kubectl -n localreplica-system rollout restart daemonset/localreplica-node\nk3s kubectl -n localreplica-system rollout status daemonset/localreplica-node --timeout=600s',900)
 passed('detached node agent restarted and retained persistent volume inventory')
 apply(pod('reader',high_read+'test "$(cat /data/value)" = localreplica-persistent-data; sha256sum -c /data/hash; sleep 3600'))
 command('k3s kubectl wait --for=condition=Ready pod/reader --timeout=600s\nk3s kubectl exec reader -- sha256sum -c /data/hash',700)
 passed('Pod recreated on same PVC; payload and checksum preserved')
 if a.high_offset_check:passed('sparse file data beyond 2 GiB matches its checksum after NBD teardown and remount')
 command('k3s kubectl delete pod reader --wait=true --timeout=180s',240)
 apply(pod('readonly','if echo forbidden >/data/value; then exit 1; fi; test "$(cat /data/value)" = localreplica-persistent-data; sha256sum -c /data/hash; sleep 3600',readonly=True))
 command('k3s kubectl wait --for=condition=Ready pod/readonly --timeout=600s\nk3s kubectl exec readonly -- sha256sum -c /data/hash',700)
 passed('readonly publication rejects writes and preserves prior data')
 command('v=$(k3s kubectl -n localreplica-system get localreplicavolumes -o jsonpath="{.items[0].metadata.name}")\necho "$v" >/work/finalizer-volume\nk3s kubectl -n localreplica-system patch localreplicavolumes "$v" --type=json -p \'[{"op":"add","path":"/metadata/finalizers/-","value":"tests.localreplica.csi.hann.in/protect"}]\'')
 command('k3s kubectl delete pod readonly --wait=true --timeout=180s\nk3s kubectl delete pvc test --wait=true --timeout=180s',450)
 command('v=$(cat /work/finalizer-volume)\nfor i in $(seq 1 120); do f=$(k3s kubectl -n localreplica-system get localreplicavolumes "$v" -o jsonpath="{.metadata.finalizers}"); [ "$f" = \'["tests.localreplica.csi.hann.in/protect"]\' ] && break; sleep 2; done\n[ "$f" = \'["tests.localreplica.csi.hann.in/protect"]\' ]\nk3s kubectl -n localreplica-system patch localreplicavolumes "$v" --type=merge -p \'{"metadata":{"finalizers":[]}}\'',300)
 passed('physical deletion preserved a foreign finalizer until its owner removed it')
 command('for i in $(seq 1 180); do [ "$(k3s kubectl -n localreplica-system get localreplicavolumes -o name | wc -l)" -eq 0 ] && [ "$(k3s kubectl get pv -o name | wc -l)" -eq 0 ] && exit 0; sleep 2; done; exit 1',400)
 command("k3s kubectl -n localreplica-system exec daemonset/localreplica-node -c node -- /bin/sh -ec 'test -z \"$(ls -A /var/lib/localreplica/volumes)\"; for p in /sys/block/nbd*/pid; do [ ! -f \"$p\" ] || exit 1; done'")
 passed('safe unpublish/unstage, physical deletion and Kubernetes PV/CRD cleanup')
 apply({'apiVersion':'storage.k8s.io/v1','kind':'StorageClass','metadata':{'name':'localreplica-retain'},'provisioner':'localreplica.csi.hann.in','reclaimPolicy':'Retain','volumeBindingMode':'WaitForFirstConsumer','parameters':{'replicas':'1'}})
 apply({'apiVersion':'v1','kind':'PersistentVolumeClaim','metadata':{'name':'retain'},'spec':{'accessModes':['ReadWriteOnce'],'storageClassName':'localreplica-retain','resources':{'requests':{'storage':a.pvc_size}}}})
 apply(pod('retain-writer','echo retained-value >/data/retained; sync; sleep 3600',claim='retain'))
 command('k3s kubectl wait --for=condition=Ready pod/retain-writer --timeout=600s',700)
 pv=command('printf "RETAIN_PV="; k3s kubectl get pvc retain -o jsonpath="{.spec.volumeName}"; echo').split('RETAIN_PV=')[1].splitlines()[0].strip()
 command('k3s kubectl delete pod retain-writer --wait=true --timeout=180s\nk3s kubectl delete pvc retain --wait=true --timeout=180s',450)
 command('test "$(k3s kubectl get pv '+pv+' -o jsonpath="{.status.phase}")" = Released\ntest "$(k3s kubectl -n localreplica-system get localreplicavolumes -o name | wc -l)" -eq 1')
 command("k3s kubectl patch pv "+pv+" --type=merge -p '{\"spec\":{\"claimRef\":null}}'")
 apply({'apiVersion':'v1','kind':'PersistentVolumeClaim','metadata':{'name':'adopt'},'spec':{'accessModes':['ReadWriteOnce'],'storageClassName':'localreplica-retain','volumeName':pv,'resources':{'requests':{'storage':a.pvc_size}}}})
 apply(pod('retain-reader','test "$(cat /data/retained)" = retained-value; sleep 3600',claim='adopt'))
 command('k3s kubectl wait --for=condition=Ready pod/retain-reader --timeout=600s\nk3s kubectl exec retain-reader -- cat /data/retained',700)
 passed('Retain preserved data after PVC deletion and explicit PV rebinding')
 command('k3s kubectl delete pod retain-reader --wait=true --timeout=180s\nk3s kubectl delete pvc adopt --wait=true --timeout=180s',450)
 command('k3s kubectl delete pv '+pv+'\nk3s kubectl -n localreplica-system delete localreplicavolumes --all --wait=true --timeout=180s',250)
 command("k3s kubectl -n localreplica-system exec daemonset/localreplica-node -c node -- /bin/sh -ec 'test -z \"$(ls -A /var/lib/localreplica/volumes)\"'")
 passed('explicit retained-volume disposal honoured finalizer and physical cleanup')
 status='passed'
except BaseException:
 status='failed'
 try:print(command('k3s kubectl get pods -A -o wide || true; k3s kubectl get events -A --sort-by=.lastTimestamp | tail -35 || true; k3s kubectl -n localreplica-system logs -l app=localreplica-node -c node --tail=60 || true; k3s kubectl -n localreplica-system logs -l app=localreplica-controller -c controller --tail=40 || true; tail -50 /work/k3s.log; true',120),flush=True)
 except Exception:pass
 raise
finally:
 process.kill();process.wait(timeout=20)
 (out/'report.json').write_text(json.dumps({'status':locals().get('status','failed'),'checks':checks,'binary_sha256':hashlib.sha256(binary.read_bytes()).hexdigest(),'pvc_size':a.pvc_size,'mounted_restart':a.mounted_restart,'high_offset_check':a.high_offset_check,'scope':'real single-node k3s inside QEMU VM, hostNetwork test Pods, real CSI sidecars, NBD/ext4; no host Kubernetes or NBD'},indent=2)+'\n')
