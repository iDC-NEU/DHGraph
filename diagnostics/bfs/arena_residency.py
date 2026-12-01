"""Match glibc-owned heap ranges to the archived first-BFS smaps on this host.

GDB reads DWARF from the installed libc file only. Read a bounded set of malloc
metadata words from the specified benchmark without attaching or stopping it.
"""
import gzip
import json
import os
from pathlib import Path
import re
import struct
import subprocess
import sys
import time

case=Path(sys.argv[1])
data=case/"ours"
dest=data/"diagnostic"/"allocator-arenas.json"
snap=next(data.glob("smaps-bfs-1-begin-*.txt.gz"))
pid=int(snap.name.split("-")[4].split(".")[0])
proc=Path(f"/proc/{pid}")
binpath=(proc/"exe").resolve()
assert binpath.name=="bench" and str(binpath).startswith("/Neu/system-comparison/build/")
unit=json.loads((data/"limits.json").read_text())["unit"]
assert unit in (proc/"cgroup").read_text()
before=(proc/"maps").read_text().splitlines()
lib=Path(next(l.split()[-1] for l in before if l.endswith("/libc.so.6")))
libbase=int(next(l.split()[0].split("-")[0] for l in before if l.endswith(str(lib)) and int(l.split()[2],16)==0),16)
build_id=re.search(r"Build ID: (\w+)",subprocess.check_output(["readelf","-n",str(lib)],text=True))[1]
expr=["(void*)&main_arena","(unsigned long)&((struct malloc_state*)0)->next",
      "(unsigned long)&((struct malloc_state*)0)->top","(unsigned long)&((struct malloc_state*)0)->system_mem"]
cmd=["gdb","-q","--nx","--batch",str(lib)]
for q in expr:cmd+=["-ex","p/x "+q]
cmd+=["-ex","ptype /o heap_info"]
dwarf=subprocess.check_output(cmd,text=True,env={**os.environ,"DEBUGINFOD_URLS":""})
sym,nxt,topoff,sysoff=[int(h,16) for h in re.findall(r"^\$\d+ = (0x[0-9a-f]+)",dwarf,re.M)]
for i,key in enumerate(["ar_ptr","prev","size","mprotect_size","pagesize"]):
    assert re.search(r"/\*\s*"+str(i*8)+r"\s*\|\s*8\s*\*/[^\n]*\b"+key+r";",dwarf),dwarf
main=libbase+sym
fd=os.open(proc/"mem",os.O_RDONLY)
def words(address,count):
    return struct.unpack("<"+"Q"*count,os.pread(fd,8*count,address))
owned=[];arenas=[];seen=set();flags=[]
a=main;block=64<<20
try:
    for _ in range(4096):
        if a in seen:break
        seen.add(a)
        nxt_a,=words(a+nxt,1); top,=words(a+topoff,1); system_bytes,=words(a+sysoff,1)
        found=set()
        if a!=main:
            base=top//block*block
            while base:
                if base in found or len(found)>8192:raise ValueError("invalid heap chain")
                found.add(base)
                ar,prev,size,protected,page=words(base,5)
                if not (ar==a and 0<size<=protected<=block and page==os.sysconf("SC_PAGE_SIZE")
                        and size%page==0 and prev%block==0):
                    flags.append("heap header failed ownership check");break
                owned.append((base,base+size))
                base=prev
        arenas.append(dict(address=hex(a),system_bytes=system_bytes,heaps=len(found)))
        a=nxt_a
    assert a==main and len(seen)==len(arenas)
finally:os.close(fd)
# Compare the archived mapping with its current address/permissions. Sum a VMA
# only if its full archived extent is covered by independently validated heaps.
def fields(line):
    f=line.split(None,5);lo,hi=[int(x,16) for x in f[0].split("-")]
    return lo,hi,f[1],f[5].strip() if len(f)>5 else ""
present={fields(l) for l in before}
merged=[]
for lo,hi in sorted(owned):
    if merged and lo<=merged[-1][1]:merged[-1]=(merged[-1][0],max(hi,merged[-1][1]))
    else:merged.append((lo,hi))
sm=[]
for line in gzip.open(snap,"rt"):
    if re.match(r"^[0-9a-f]+-[0-9a-f]+ ",line):
        lo,hi,perms,path=fields(line)
        sm.append([lo,hi,perms,path,0])
    elif line.startswith("Anonymous:"):sm[-1][-1]=int(line.split()[1])*1024
matched=[]
for lo,hi,perms,path,rss in sm:
    if path=="[heap]":
        # The original smaps label identifies the main arena directly.
        matched.append(dict(role="main",start=hex(lo),end=hex(hi),virtual=hi-lo,anon=rss))
    elif (lo,hi,perms,path) in present and perms.startswith("rw") and not path and any(start<=lo and hi<=end for start,end in merged):
        matched.append(dict(role="thread",start=hex(lo),end=hex(hi),virtual=hi-lo,anon=rss))
alloc=next(l for l in (data/"diagnostic/pre-bfs.objects").read_text().splitlines() if l.startswith("allocator ")).split()
arena_bytes,hblkhd,inuse,free=map(int,alloc[1:])
resident=sum(x["anon"] for x in matched);extent=sum(x["virtual"] for x in matched)
j=dict(pid=pid,binary=str(binpath),libc=str(lib),libc_build_id=build_id,observed_unix_s=time.time(),
  observed_monotonic_s=time.monotonic(),archived_smaps=snap.name,debug_layout=dwarf,arenas=arenas,
  validated_heap_ranges=[[hex(a),hex(b)] for a,b in owned],matched_vmas=matched,validation_notes=flags,
  pre_bfs_arena=arena_bytes,pre_bfs_inuse=inuse,pre_bfs_free=free,pre_bfs_hblkhd=hblkhd,
  matched_extent=extent,matched_resident=resident,matched_main_resident=sum(x["anon"] for x in matched if x["role"]=="main"),
  resident_outside_inuse_lower=max(0,resident-inuse),
  unresolved_arena_extent=max(0,arena_bytes-extent))
temp=dest.with_suffix(".tmp")
temp.write_text(json.dumps(j,indent=2)+"\n");temp.replace(dest)
print(pid,len(arenas),len(owned),len(matched),resident,extent,arena_bytes,inuse,free,flags)
