#!/usr/bin/env python3
"""Isolated LocalReplica E2E VM runner. No networking, KVM, host block devices or root."""
import argparse,os,subprocess,sys,json,hashlib
from pathlib import Path
p=argparse.ArgumentParser();p.add_argument('--packages',type=Path,required=True);p.add_argument('--binary',type=Path,required=True);p.add_argument('--output-dir',type=Path,required=True);a=p.parse_args()
a.packages=a.packages.resolve();a.binary=a.binary.resolve();out=a.output_dir.resolve();out.mkdir(exist_ok=False)
subprocess.run([sys.executable,str(Path(__file__).with_name('build-initramfs.py')),'--packages',str(a.packages),'--binary',str(a.binary),'--output',str(out/'initramfs.cpio.gz')],check=True)
with (out/'scratch.raw').open('xb') as f:f.truncate(256<<20)
subprocess.run(['/usr/sbin/mkfs.ext4','-q','-F',str(out/'scratch.raw')],check=True)
env=os.environ.copy();env['LD_LIBRARY_PATH']=str(a.packages/'usr/lib/x86_64-linux-gnu')+':'+env.get('LD_LIBRARY_PATH','')
kernel=next(a.packages.glob('boot/vmlinuz-*'))
cmd=[str(a.packages/'usr/bin/qemu-system-x86_64'),'-L',str(a.packages/'usr/share/qemu'),'-accel','tcg','-cpu','max','-m','768','-smp','2','-nodefaults','-display','none','-serial','stdio','-monitor','none','-nic','none','-no-reboot','-bios',str(a.packages/'usr/share/seabios/bios.bin'),'-kernel',str(kernel),'-initrd',str(out/'initramfs.cpio.gz'),'-append','console=ttyS0 rdinit=/init panic=-1 quiet','-drive',f'file={out}/scratch.raw,format=raw,if=ide']
checks=[]
for boot,marker in [(1,'LOCALREPLICA_VM_ALL_PASS'),(2,'LOCALREPLICA_VM_REBOOT_PASS')]:
 log=out/f'boot-{boot}.log'
 with log.open('wb') as f:subprocess.run(cmd,env=env,stdout=f,stderr=subprocess.STDOUT,timeout=300,check=True)
 text=log.read_text(errors='replace')
 if marker not in text or 'LOCALREPLICA_VM_FAIL' in text:print(text);sys.exit(f'VM boot {boot} failed; see {log}')
 for line in text.splitlines():
  if 'LOCALREPLICA_VM_' in line:print(line,flush=True)
  if line.startswith('LOCALREPLICA_VM_PASS:'):checks.append(line)
print(f'PASS: two-boot NBD/ext4 recovery; logs and test disk: {out}')

(out/'report.json').write_text(json.dumps({'status':'passed','checks':checks,'binary_sha256':hashlib.sha256(a.binary.read_bytes()).hexdigest(),'scope':'single VM, graceful reboot; no network or abrupt power-loss validation'},indent=2)+'\n')
