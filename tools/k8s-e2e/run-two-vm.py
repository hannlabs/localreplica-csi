#!/usr/bin/env python3
"""Two real k3s nodes in isolated QEMU VMs. Private Ethernet only; no host k3s/NBD."""
import argparse,base64,hashlib,json,os,queue,secrets,shutil,socket,subprocess,threading,time
from pathlib import Path
p=argparse.ArgumentParser();p.add_argument('--packages',type=Path,required=True);p.add_argument('--binary',type=Path,required=True);p.add_argument('--k3s',type=Path,required=True);p.add_argument('--images',type=Path,required=True);p.add_argument('--output-dir',type=Path,required=True);p.add_argument('--recovery',action='store_true');p.add_argument('--automatic-failover',action='store_true');a=p.parse_args()
repo=Path(__file__).resolve().parents[2];out=a.output_dir.resolve();out.mkdir(exist_ok=False);pkg=a.packages.resolve();binary=a.binary.resolve();checks=[];vms=[]
def run(cmd):subprocess.run([str(x) for x in cmd],check=True,stdout=subprocess.DEVNULL,stderr=subprocess.PIPE)
pki=out/'pki';pki.mkdir();tls=out/'tls';tls.mkdir();token=out/'join-token';token.write_text(secrets.token_hex(32));token.chmod(0o600)
run(['openssl','req','-x509','-newkey','rsa:2048','-nodes','-keyout',pki/'ca.key','-out',tls/'ca.pem','-subj','/CN=localreplica-isolated-test-ca','-days','2'])
for node in ['localreplica-a','localreplica-b']:
 run(['openssl','req','-newkey','rsa:2048','-nodes','-keyout',tls/f'{node}.key','-out',pki/f'{node}.csr','-subj',f'/CN={node}'])
 ext=pki/f'{node}.ext';ext.write_text(f'basicConstraints=CA:FALSE\nsubjectAltName=DNS:{node}\nextendedKeyUsage=serverAuth,clientAuth\n')
 run(['openssl','x509','-req','-in',pki/f'{node}.csr','-CA',tls/'ca.pem','-CAkey',pki/'ca.key','-CAcreateserial','-out',tls/f'{node}.pem','-days','2','-extfile',ext])
for node,ip,role in [('localreplica-a','10.88.0.1','server'),('localreplica-b','10.88.0.2','agent')]:
 print('Preparing',node,flush=True)
 run(['python3',Path(__file__).with_name('run-vm.py'),'--prepare-only','--pod-network','--controller-node','localreplica-a','--packages',pkg,'--binary',binary,'--k3s',a.k3s.resolve(),'--images',a.images.resolve(),'--output-dir',out/node,'--node-name',node,'--node-ip',ip,'--server-ip','10.88.0.1','--role',role,'--token-file',token,'--tls-directory',tls])
s=socket.socket();s.bind(('127.0.0.1',0));port=s.getsockname()[1];s.close()
s=socket.socket(socket.AF_INET,socket.SOCK_DGRAM);s.bind(('127.0.0.1',0));port_b=s.getsockname()[1];s.close()
boots={}
env=os.environ.copy();env['LD_LIBRARY_PATH']=str(pkg/'usr/lib/x86_64-linux-gnu')+':'+env.get('LD_LIBRARY_PATH','')
class VM:
 def __init__(self,node,side):
  self.node=node;self.root=out/node;self.q=queue.Queue();boots[node]=boots.get(node,0)+1;self.log=(self.root/('serial.log' if boots[node]==1 else f'serial-boot{boots[node]}.log')).open('w')
  for path in [self.root/'diagnostic.sock',self.root/'qmp.sock']:
   if path.exists():path.unlink()
  cmd=[pkg/'usr/bin/qemu-system-x86_64','-L',pkg/'usr/share/qemu','-accel','tcg','-cpu','max','-m','3072','-smp','3','-nodefaults','-display','none','-serial','stdio','-serial',f'unix:{self.root}/diagnostic.sock,server=on,wait=off','-qmp',f'unix:{self.root}/qmp.sock,server=on,wait=off','-no-reboot','-bios',pkg/'usr/share/seabios/bios.bin','-kernel',next(pkg.glob('boot/vmlinuz-*')),'-initrd',self.root/'boot/initramfs.gz','-append','console=ttyS0 rdinit=/init panic=-1 quiet random.trust_cpu=on','-drive',f'file={self.root}/disk.raw,format=raw,if=ide,cache=none','-device','virtio-rng-pci','-netdev',f'socket,id=link,udp=127.0.0.1:{port_b if node=="localreplica-a" else port},localaddr=127.0.0.1:{port if node=="localreplica-a" else port_b}','-device','e1000,netdev=link,id=nic,romfile=,mac=52:54:00:00:88:'+('01' if node=='localreplica-a' else '02')]
  self.p=subprocess.Popen([str(x) for x in cmd],env=env,stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True,bufsize=1);vms.append(self)
  def reader():
   for line in self.p.stdout:self.log.write(line);self.log.flush();self.q.put(line)
  threading.Thread(target=reader,daemon=True).start()
 def wait(self,marker,timeout=180):
  deadline=time.monotonic()+timeout;lines=[]
  while time.monotonic()<deadline:
   try:line=self.q.get(timeout=1)
   except queue.Empty:
    if self.p.poll() is not None:raise RuntimeError(self.node+' VM exited')
    continue
   lines.append(line)
   if line.startswith(marker):return ''.join(lines)
  raise TimeoutError(self.node+': '+marker)
 def command(self,script,timeout=600):
  token='DONE_'+str(time.monotonic_ns());encoded=base64.b64encode(('set -eu\n'+script+'\n').encode()).decode()
  with (out/'commands.jsonl').open('a') as f:f.write(json.dumps({'node':self.node,'token':token,'script':script})+'\n')
  self.p.stdin.write(f'echo {encoded} | base64 -d | sh; printf "{token}:%s\\n" "$?"\n');self.p.stdin.flush();r=self.wait(token,timeout)
  if token+':0' not in r:raise RuntimeError(r)
  return r
 def qmp(self,up):
  with socket.socket(socket.AF_UNIX) as s:
   s.connect(str(self.root/'qmp.sock'));f=s.makefile('rwb',buffering=0);f.readline()
   for request in [{'execute':'qmp_capabilities'},{'execute':'set_link','arguments':{'name':'nic','up':up}}]:
    f.write(json.dumps(request).encode()+b'\n')
    while True:
     r=json.loads(f.readline())
     if 'error' in r:raise RuntimeError(r)
     if 'return' in r:break
 def cut(self):
  if self.p.poll() is None:self.p.kill();self.p.wait(timeout=20)
def passed(label):checks.append(label);print('PASS:',label,flush=True)
def apply(obj):
 data=base64.b64encode(json.dumps(obj).encode()).decode();server.command(f'echo {data} | base64 -d | k3s kubectl apply -f -')
def replica_state(volume):
 result=server.command(f'printf "STATE_BEGIN\\n"; cat /var/lib/localreplica/replicas/{volume}/state.json; printf "\\nSTATE_END\\n"')
 return json.loads(result.split('STATE_BEGIN\n')[1].split('\nSTATE_END')[0])
def verify_layers(volume,state):
 for layer in state['layers']:
  path=f'/var/lib/localreplica/replicas/{volume}/'+layer['name'];r=server.command(f'sha256sum {path}')
  if layer['sha256'] not in r:raise RuntimeError('replica layer checksum mismatch')
try:
 server=VM('localreplica-a','listen');server.wait('LOCALREPLICA_K8S_VM_READY')
 worker=VM('localreplica-b','connect');worker.wait('LOCALREPLICA_K8S_VM_READY')
 server.command('for i in $(seq 1 600); do k3s kubectl get --raw=/readyz >/dev/null 2>&1 && exit 0; sleep 2; done; exit 1',1500)
 server.command('for i in $(seq 1 300); do [ "$(k3s kubectl get nodes -o name | wc -l)" -eq 2 ] && exit 0; sleep 2; done; exit 1',700)
 server.command('k3s kubectl wait --for=condition=Ready nodes --all --timeout=600s',700)
 passed('two real k3s nodes Ready with flannel Pod networking over isolated virtual Ethernet')
 server.command('k3s kubectl apply -f /work/assets/crd.json\nk3s kubectl wait --for=condition=Established crd/localreplicavolumes.storage.localreplica.hann.in --timeout=120s\nk3s kubectl apply -f /work/assets/install.json')
 server.command('k3s kubectl -n localreplica-system rollout status deployment/localreplica-controller --timeout=600s\nk3s kubectl -n localreplica-system rollout status daemonset/localreplica-node --timeout=600s',1300)
 passed('CSI controller and TLS-enabled node agents ready on both VMs')
 apply({'apiVersion':'v1','kind':'PersistentVolumeClaim','metadata':{'name':'replicated'},'spec':{'accessModes':['ReadWriteOnce'],'storageClassName':'localreplica-csi','resources':{'requests':{'storage':'64Mi'}}}})
 apply({'apiVersion':'v1','kind':'Pod','metadata':{'name':'writer'},'spec':{'nodeSelector':{'kubernetes.io/hostname':'localreplica-b'},'hostNetwork':False,'dnsPolicy':'Default','tolerations':[{'operator':'Exists'}],'restartPolicy':'Never','containers':[{'name':'app','image':'localreplica-csi:e2e','imagePullPolicy':'Never','command':['/bin/sh','-ec','echo replicated-payload >/data/value; dd if=/dev/urandom of=/data/random bs=65536 count=16; sha256sum /data/random >/data/hash; sync; sleep 3600'],'volumeMounts':[{'name':'data','mountPath':'/data'}]}],'volumes':[{'name':'data','persistentVolumeClaim':{'claimName':'replicated'}}]}})
 server.command('k3s kubectl wait --for=condition=Ready pod/writer --timeout=600s\nk3s kubectl exec writer -- sha256sum -c /data/hash',700)
 volume=server.command('printf "VOLUME="; k3s kubectl -n localreplica-system get localreplicavolumes -o jsonpath="{.items[0].metadata.name}"; echo').split('VOLUME=')[1].splitlines()[0].strip()
 server.command('for i in $(seq 1 300); do phase=$(k3s kubectl -n localreplica-system get localreplicavolumes '+volume+' -o jsonpath="{.status.replica.phase}"); [ "$phase" = Synced ] && exit 0; sleep 2; done; exit 1',700)
 first=replica_state(volume);verify_layers(volume,first)
 passed('replicas=2 provisioned automatically; background mTLS delivery committed verified checkpoint files')
 poduid=server.command('printf "UID="; k3s kubectl get pod writer -o jsonpath="{.metadata.uid}"; echo').split('UID=')[1].splitlines()[0].strip()
 pv=server.command('printf "PV="; k3s kubectl get pvc replicated -o jsonpath="{.spec.volumeName}"; echo').split('PV=')[1].splitlines()[0].strip()
 mount=f'/var/lib/kubelet/pods/{poduid}/volumes/kubernetes.io~csi/{pv}/mount'
 worker.command('/usr/bin/busybox find /work/k3s/data -name iptables | head -1 >/work/test-iptables\niptables=$(cat /work/test-iptables)\n"$iptables" -I OUTPUT -p tcp --dport 7443 -j DROP\necho blocked-write >'+mount+'/blocked; sync\nfor i in $(seq 1 300); do [ -f /var/lib/localreplica/volumes/'+volume+'/pins/internal-rolling.json ] && exit 0; sleep 0.1; done; exit 1',90)
 passed('replication port blocked after initial commit; source persisted an in-flight pin')
 worker.qmp(False)
 worker.command(f'echo partition-write >{mount}/partition; sync; test "$(cat {mount}/value)" = replicated-payload')
 passed('primary mounted PVC continued local writes with virtual network disconnected')
 worker.qmp(True)
 worker.command('iptables=$(cat /work/test-iptables); "$iptables" -D OUTPUT -p tcp --dport 7443 -j DROP')
 server.command('for i in $(seq 1 30); do k3s kubectl exec writer -- sh -ec "test -s /data/partition; sha256sum -c /data/hash" && exit 0; sleep 1; done; exit 1',90)
 server.command('for i in $(seq 1 300); do seq=$(k3s kubectl -n localreplica-system get localreplicavolumes '+volume+' -o jsonpath="{.status.replica.checkpoint_seq}"); [ "${seq:-0}" -gt '+str(first['checkpoint_seq'])+' ] && exit 0; sleep 2; done; exit 1',700)
 resumed=replica_state(volume);verify_layers(volume,resumed)
 passed('background retry after reconnection advanced the complete replica checkpoint')
 server.command('k3s kubectl delete pod writer --wait=true --timeout=180s\nk3s kubectl delete pvc replicated --wait=true --timeout=180s',450)
 server.command('for i in $(seq 1 180); do [ "$(k3s kubectl -n localreplica-system get localreplicavolumes -o name | wc -l)" -eq 0 ] && [ "$(k3s kubectl get pv -o name | wc -l)" -eq 0 ] && exit 0; sleep 2; done; exit 1',400)
 server.command('test -z "$(/usr/bin/busybox ls -A /var/lib/localreplica/replicas)"')
 worker.command('test -z "$(/usr/bin/busybox ls -A /var/lib/localreplica/volumes)"')
 passed('Kubernetes Delete lifecycle removed primary and replica before releasing protection')
 if a.recovery:
  apply({'apiVersion':'v1','kind':'PersistentVolumeClaim','metadata':{'name':'recover-source'},'spec':{'accessModes':['ReadWriteOnce'],'storageClassName':'localreplica-csi','resources':{'requests':{'storage':'64Mi'}}}})
  def recovery_pod(name,claim,node,script):
   return {'apiVersion':'v1','kind':'Pod','metadata':{'name':name},'spec':{'nodeSelector':{'kubernetes.io/hostname':node},'tolerations':[{'operator':'Exists'}],'restartPolicy':'Never','containers':[{'name':'app','image':'localreplica-csi:e2e','imagePullPolicy':'Never','command':['/bin/sh','-ec',script],'volumeMounts':[{'name':'data','mountPath':'/data'}]}],'volumes':[{'name':'data','persistentVolumeClaim':{'claimName':claim}}]}}
  apply(recovery_pod('recovery-writer','recover-source','localreplica-b','echo durable-before-fence >/data/value; dd if=/dev/urandom of=/data/random bs=65536 count=16; sha256sum /data/random >/data/hash; sync; sleep 3600'))
  server.command('k3s kubectl wait --for=condition=Ready pod/recovery-writer --timeout=600s\nk3s kubectl exec recovery-writer -- sha256sum -c /data/hash',700)
  original=server.command('printf "ORIGINAL="; k3s kubectl -n localreplica-system get localreplicavolumes -o jsonpath="{.items[0].metadata.name}"; echo').split('ORIGINAL=')[1].splitlines()[0].strip()
  snap=worker.command('printf "STATE_BEGIN\n"; cat /var/lib/localreplica/volumes/'+original+'/state.json; printf "\nSTATE_END\n"')
  floor=json.loads(snap.split('STATE_BEGIN\n')[1].split('\nSTATE_END')[0])['checkpoint_seq']
  server.command('k3s kubectl exec recovery-writer -- sh -ec "echo sync-barrier >/data/synced; sync"')
  server.command('for i in $(seq 1 300); do n=$(k3s kubectl -n localreplica-system get localreplicavolumes '+original+' -o jsonpath="{.status.replica.checkpoint_seq}"); [ "${n:-0}" -gt '+str(floor)+' ] && exit 0; sleep 2; done; exit 1',700)
  before=replica_state(original)
  uid=server.command('printf "UID="; k3s kubectl get pod recovery-writer -o jsonpath="{.metadata.uid}"; echo').split('UID=')[1].splitlines()[0].strip()
  pv=server.command('printf "PV="; k3s kubectl get pvc recover-source -o jsonpath="{.spec.volumeName}"; echo').split('PV=')[1].splitlines()[0].strip()
  worker.command('iptables=$(cat /work/test-iptables); "$iptables" -I OUTPUT -p tcp --dport 7443 -j DROP\necho must-be-rolled-back >/var/lib/kubelet/pods/'+uid+'/volumes/kubernetes.io~csi/'+pv+'/mount/unreplicated; sync')
  worker.cut();assert worker.p.poll() is not None
  passed('old writer VM physically fenced by SIGKILL before recovery acknowledgement')
  server.command('k3s kubectl delete pod recovery-writer --force --grace-period=0')
  apply({'apiVersion':'storage.k8s.io/v1','kind':'StorageClass','metadata':{'name':'localreplica-recovery'},'provisioner':'localreplica.csi.hann.in','reclaimPolicy':'Delete','volumeBindingMode':'WaitForFirstConsumer','parameters':{'replicas':'2','replicaIntervalSeconds':'5','recoverySource':original,'fenceAcknowledgement':'old-writer-stopped','dataLossAcknowledgement':'rollback-to-complete-replica'}})
  apply({'apiVersion':'v1','kind':'PersistentVolumeClaim','metadata':{'name':'restored'},'spec':{'accessModes':['ReadWriteOnce'],'storageClassName':'localreplica-recovery','resources':{'requests':{'storage':'64Mi'}}}})
  apply(recovery_pod('restored','restored','localreplica-a','test "$(cat /data/value)" = durable-before-fence; test ! -e /data/unreplicated; sha256sum -c /data/hash; echo after-recovery >/data/new-owner; sync; sleep 3600'))
  server.command('k3s kubectl wait --for=condition=Ready pod/restored --timeout=600s\nk3s kubectl exec restored -- sh -ec "test ! -e /data/unreplicated; sha256sum -c /data/hash; cat /data/new-owner"',700)
  recovered=server.command('printf "RECOVERED="; k3s kubectl -n localreplica-system get localreplicavolumes -o jsonpath=\'{.items[?(@.spec.recovery)].metadata.name}\'; echo').split('RECOVERED=')[1].splitlines()[0].strip()
  state=server.command('printf "STATE_BEGIN\n"; cat /var/lib/localreplica/volumes/'+recovered+'/state.json; printf "\nSTATE_END\n"')
  epoch=json.loads(state.split('STATE_BEGIN\n')[1].split('\nSTATE_END')[0])['writer_epoch'];assert epoch==before['writer_epoch']+1
  passed('CSI recovery restored complete filesystem, rolled back unsent writes and advanced epoch exactly once')
  worker=VM('localreplica-b','connect');worker.wait('LOCALREPLICA_K8S_VM_READY')
  server.command('k3s kubectl wait --for=condition=Ready node/localreplica-b --timeout=600s\nk3s kubectl -n localreplica-system rollout status daemonset/localreplica-node --timeout=600s',1300)
  server.command('for i in $(seq 1 300); do phase=$(k3s kubectl -n localreplica-system get localreplicavolumes '+recovered+' -o jsonpath="{.status.replica.phase}"); e=$(k3s kubectl -n localreplica-system get localreplicavolumes '+recovered+' -o jsonpath="{.status.replica.writer_epoch}"); [ "$phase" = Synced ] && [ "${e:-0}" -eq '+str(epoch)+' ] && exit 0; sleep 2; done; exit 1',700)
  passed('returning old node received the new epoch as follower without reclaiming old write authority')
  apply(recovery_pod('stale-writer','recover-source','localreplica-b','echo unsafe >/data/should-not-run; sleep 3600'))
  server.command('for i in $(seq 1 120); do k3s kubectl get events --field-selector=involvedObject.name=stale-writer -o jsonpath="{.items[*].message}" | grep -q "retired volume cannot be staged" && exit 0; sleep 2; done; exit 1',300)
  passed('real kubelet retry of old PVC was rejected as retired')
  server.command('k3s kubectl delete pod stale-writer --wait=true --timeout=180s\nk3s kubectl delete pvc recover-source --wait=true --timeout=180s',450)
  server.command('k3s kubectl delete pod restored --wait=true --timeout=180s\nk3s kubectl delete pvc restored --wait=true --timeout=180s',450)
  server.command('for i in $(seq 1 180); do [ "$(k3s kubectl -n localreplica-system get localreplicavolumes -o name | wc -l)" -eq 0 ] && [ "$(k3s kubectl get pv -o name | wc -l)" -eq 0 ] && exit 0; sleep 2; done; exit 1',400)
  for vm in [server,worker]:vm.command('test -z "$(/usr/bin/busybox ls -A /var/lib/localreplica/volumes)"; test -z "$(/usr/bin/busybox ls -A /var/lib/localreplica/replicas)"')
  passed('recovered workload and retired source cleaned up both primary and follower data')
 if a.automatic_failover:
  # No cloud API or external fencing program: Kubernetes readiness and Lease expiry drive recovery.
  apply({'apiVersion':'storage.k8s.io/v1','kind':'StorageClass','metadata':{'name':'localreplica-auto'},'provisioner':'localreplica.csi.hann.in','reclaimPolicy':'Retain','volumeBindingMode':'WaitForFirstConsumer','parameters':{'replicas':'2','replicaIntervalSeconds':'5','failover':'automatic','dataLossAcknowledgement':'rollback-to-complete-replica','writerLeaseSeconds':'30','nodeNotReadyTimeoutSeconds':'120','maxCheckpointAgeSeconds':'1800'}})
  apply({'apiVersion':'v1','kind':'PersistentVolumeClaim','metadata':{'name':'stable-data'},'spec':{'accessModes':['ReadWriteOnce'],'storageClassName':'localreplica-auto','resources':{'requests':{'storage':'64Mi'}}}})
  app={'apiVersion':'apps/v1','kind':'Deployment','metadata':{'name':'stable'},'spec':{'replicas':1,'strategy':{'type':'Recreate'},'selector':{'matchLabels':{'app':'stable'}},'template':{'metadata':{'labels':{'app':'stable'}},'spec':{'affinity':{'nodeAffinity':{'preferredDuringSchedulingIgnoredDuringExecution':[{'weight':100,'preference':{'matchExpressions':[{'key':'kubernetes.io/hostname','operator':'In','values':['localreplica-b']}]}}]}},'containers':[{'name':'app','image':'localreplica-csi:e2e','imagePullPolicy':'Never','command':['/bin/sh','-ec','if [ ! -f /data/hash ]; then echo stable-payload >/data/value; dd if=/dev/urandom of=/data/random bs=65536 count=16; sha256sum /data/random >/data/hash; sync; fi; sleep 3600'],'volumeMounts':[{'name':'data','mountPath':'/data'}]}],'volumes':[{'name':'data','persistentVolumeClaim':{'claimName':'stable-data'}}]}}}}
  apply(app)
  server.command('k3s kubectl rollout status deployment/stable --timeout=600s; k3s kubectl exec deployment/stable -- sha256sum -c /data/hash',700)
  def get_json(command):
   r=server.command('printf "JSON_BEGIN\\n"; '+command+'; printf "\\nJSON_END\\n"')
   return json.loads(r.split('JSON_BEGIN\n')[1].split('\nJSON_END')[0])
  claim=get_json('k3s kubectl get pvc stable-data -o json');bound=get_json('k3s kubectl get pv '+claim['spec']['volumeName']+' -o json');stable_id=bound['spec']['csi']['volumeHandle']
  stable=get_json('k3s kubectl -n localreplica-system get localreplicavolumes '+stable_id+' -o json')
  assert stable['spec']['node_id']=='localreplica-b',stable
  server.command('for i in $(seq 1 300); do p=$(k3s kubectl -n localreplica-system get localreplicavolumes '+stable_id+' -o jsonpath="{.status.replica.phase}"); [ "$p" = Synced ] && exit 0; sleep 2; done; exit 1',700)
  # Keep the old VM alive and isolate its virtual network. A short outage must
  # not migrate; after the continuous node timeout the replica takes over.
  worker.command('iptables=$(cat /work/test-iptables); "$iptables" -I OUTPUT -p tcp --dport 7443 -j DROP')
  worker.qmp(False)
  server.command('sleep 40; test "$(k3s kubectl -n localreplica-system get localreplicavolumes '+stable_id+' -o jsonpath="{.spec.writer_epoch}")" = 1',90)
  passed('short NotReady interval did not abandon the stable PVC writer')
  server.command('for i in $(seq 1 300); do e=$(k3s kubectl -n localreplica-system get localreplicavolumes '+stable_id+' -o jsonpath="{.spec.writer_epoch}"); [ "$e" = 2 ] && exit 0; sleep 2; done; exit 1',700)
  server.command('k3s kubectl rollout status deployment/stable --timeout=600s; k3s kubectl exec deployment/stable -- sh -ec \'test "$(cat /data/value)" = stable-payload; sha256sum -c /data/hash\'',700)
  after_claim=get_json('k3s kubectl get pvc stable-data -o json');after_bound=get_json('k3s kubectl get pv '+claim['spec']['volumeName']+' -o json')
  assert after_claim['metadata']['uid']==claim['metadata']['uid'];assert after_bound['metadata']['uid']==bound['metadata']['uid'];assert after_bound['spec']['csi']['volumeHandle']==stable_id
  passed('continuous NotReady timeout recovered unchanged PVC/PV/volumeHandle without external isolation')
  # Reboot only the isolated test VM to release its stale kernel mounts, then reconnect.
  worker.cut();worker=VM('localreplica-b','connect');worker.wait('LOCALREPLICA_K8S_VM_READY')
  server.command('k3s kubectl wait --for=condition=Ready node/localreplica-b --timeout=600s',700)
  server.command('for i in $(seq 1 300); do p=$(k3s kubectl -n localreplica-system get localreplicavolumes '+stable_id+' -o jsonpath="{.status.failover.phase}"); [ "$p" = Complete ] && exit 0; sleep 2; done; exit 1',700)
  worker.command('test -d /var/lib/localreplica/volumes/'+stable_id+'.retired-epoch-1; test -f /var/lib/localreplica/replicas/'+stable_id+'-epoch-2/state.json')
  passed('returning old node quarantined stale branch and rebuilt epoch-2 replica without automatic failback')
 status='passed'
except BaseException:
 status='failed'
 for vm in vms:
  if vm.p.poll() is None:
   try:print(vm.command('tail -35 /work/k3s.log; true',60),flush=True)
   except Exception:pass
 try:print(server.command('k3s kubectl get pods -A -o wide; k3s kubectl -n localreplica-system get localreplicavolumes -o yaml; k3s kubectl -n localreplica-system logs -l app=localreplica-node -c node --tail=60; true',120),flush=True)
 except Exception:pass
 raise
finally:
 for vm in vms:vm.cut()
 (out/'report.json').write_text(json.dumps({'status':locals().get('status','failed'),'checks':checks,'binary_sha256':hashlib.sha256(binary.read_bytes()).hexdigest(),'scope':'two isolated QEMU k3s nodes; mTLS replication and private cable disconnect; manual recovery with --recovery; stable-PVC Kubernetes-timeout recovery/rebuild with --automatic-failover; no host k3s/NBD.'},indent=2)+'\n')
