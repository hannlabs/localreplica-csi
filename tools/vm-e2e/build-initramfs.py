#!/usr/bin/env python3
"""Build a minimal newc initramfs; no root, host mounts, or host kernel changes."""
import argparse,gzip,os,re,shutil,stat,subprocess
from pathlib import Path
p=argparse.ArgumentParser();p.add_argument('--packages',type=Path,required=True);p.add_argument('--binary',type=Path,required=True);p.add_argument('--output',type=Path,required=True);p.add_argument('--init',type=Path);p.add_argument('--extras',type=Path);p.add_argument('--network',action='store_true');a=p.parse_args()
root=a.output.parent/'initramfs-root';root.mkdir(exist_ok=False)
for name in ['proc','sys','dev','tmp','run','work','mnt','usr/bin','usr/sbin','bin','sbin','etc']: (root/name).mkdir(parents=True,exist_ok=True)
def cp(src,dest):
 dest=root/str(dest).lstrip('/');dest.parent.mkdir(parents=True,exist_ok=True);shutil.copyfile(src,dest);dest.chmod(0o755)
def binary(src,dest):
 cp(src,dest)
 o=subprocess.check_output(['ldd',str(src)],text=True,stderr=subprocess.STDOUT)
 for lib in set(re.findall(r'(/[^\s()]+)',o)):
  if Path(lib).is_file():cp(lib,lib)
cp(a.packages/'usr/bin/busybox','/usr/bin/busybox')
for app in ['sh','mount','umount','insmod','mkdir','grep','kill','sleep','cat','ln','sync','poweroff','tail','dmesg','dd','sha256sum','cut','touch','ip','base64','rm','wc','head','printf','df','mv','seq']:
 os.symlink('/usr/bin/busybox',root/'usr/bin'/app)
os.symlink('/usr/bin/sh',root/'bin/sh')
binary(a.binary,'/usr/bin/localreplica-csi')
binary('/usr/sbin/mke2fs','/usr/sbin/mkfs.ext4');binary('/usr/sbin/e2fsck','/usr/sbin/e2fsck')
cp(a.init or Path(__file__).with_name('guest-init.sh'),'/init')
if a.extras:
 for f in a.extras.iterdir():
  if f.is_file(): cp(f,'/etc/'+f.name)
def module_bytes(path):
 if path.suffix=='.zst':return subprocess.check_output(['zstd','-dc',str(path)])
 if path.suffix=='.xz':
  import lzma
  return lzma.decompress(path.read_bytes())
 if path.suffix=='.gz':return gzip.decompress(path.read_bytes())
 return path.read_bytes()
if a.network:
 net=next(a.packages.glob('lib/modules/*/kernel/drivers/net/ethernet/intel/e1000/e1000.ko*'))
 (root/'e1000.ko').write_bytes(module_bytes(net))
 rng=next(a.packages.glob('lib/modules/*/kernel/drivers/char/hw_random/virtio-rng.ko*'))
 (root/'virtio-rng.ko').write_bytes(module_bytes(rng))
module=next(a.packages.glob('lib/modules/*/kernel/drivers/block/nbd.ko*'))
(root/'nbd.ko').write_bytes(module_bytes(module))
# Kernel mounts devtmpfs after init starts; console must exist before that.
with gzip.open(a.output,'wb',compresslevel=1) as out:
 def entry(name,mode,data=b'',major=0,minor=0):
  n=name.encode()+b'\0';fields=[0,mode,0,0,1,0,len(data),0,0,major,minor,len(n),0]
  h=b'070701'+b''.join(f'{x:08x}'.encode() for x in fields)
  out.write(h+n);out.write(b'\0'*((-len(h)-len(n))%4));out.write(data);out.write(b'\0'*((-len(data))%4))
 for f in sorted(root.rglob('*')):
  s=f.lstat();data=os.readlink(f).encode() if f.is_symlink() else f.read_bytes() if f.is_file() else b''
  entry(str(f.relative_to(root)),s.st_mode,data)
 entry('dev/console',stat.S_IFCHR|0o600,major=5,minor=1)
 entry('TRAILER!!!',0)
print(a.output)
