#!/usr/bin/env python3
"""Send a diagnostic script to the private second serial port of our test VM."""
import argparse,base64,socket,time
p=argparse.ArgumentParser();p.add_argument('--socket',required=True);p.add_argument('--script',required=True);p.add_argument('--timeout',type=int,default=60);a=p.parse_args()
token='DIAG_'+str(time.monotonic_ns());encoded=base64.b64encode(a.script.encode()).decode()
with socket.socket(socket.AF_UNIX) as s:
 s.settimeout(a.timeout);s.connect(a.socket)
 s.sendall(f'echo {encoded} | base64 -d | sh; printf "{token}:%s\\n" "$?"\n'.encode())
 data=b''
 while token.encode()+b':' not in data:
  part=s.recv(65536)
  if not part:raise SystemExit('VM diagnostic serial closed')
  data+=part
 print(data.decode(errors='replace'))
