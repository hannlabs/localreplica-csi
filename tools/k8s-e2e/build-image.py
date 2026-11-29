#!/usr/bin/env python3
"""Build an offline minimal test image; no host Kubernetes or NBD operations."""
import argparse,os,re,shutil,subprocess
from pathlib import Path
p=argparse.ArgumentParser();p.add_argument('--binary',type=Path,required=True);p.add_argument('--busybox',type=Path,required=True);p.add_argument('--output',type=Path,required=True);a=p.parse_args()
a.output.mkdir(exist_ok=False);root=a.output/'root';root.mkdir()
def cp(src,dst):
 dst=root/dst.lstrip('/');dst.parent.mkdir(parents=True,exist_ok=True);shutil.copyfile(src,dst);dst.chmod(0o755)
def binary(src,dst):
 cp(src,dst)
 for lib in set(re.findall(r'(/[^\s()]+)',subprocess.check_output(['ldd',str(src)],text=True,stderr=subprocess.STDOUT))):
  if Path(lib).is_file():cp(lib,lib)
binary(a.binary,'/usr/bin/localreplica-csi');binary('/usr/sbin/mke2fs','/usr/sbin/mkfs.ext4')
cp(a.busybox,'/bin/busybox')
for app in ['sh','sleep','cat','dd','sha256sum','sync','mkdir','grep','wc','rm','ls','kill','touch','stat','head','tail','true','false']:(root/'bin'/app).symlink_to('/bin/busybox')
(root/'tmp').mkdir();(root/'tmp').chmod(0o1777)
(a.output/'Dockerfile').write_text('FROM scratch\nCOPY root /\nENV PATH=/usr/bin:/usr/sbin:/bin\nENTRYPOINT ["/usr/bin/localreplica-csi"]\n')
subprocess.run(['docker','build','-t','localreplica-csi:e2e',str(a.output)],check=True)
