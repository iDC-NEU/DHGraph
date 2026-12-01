#!/usr/bin/env python3
"""Local check only (WSL, user systemd scope). Run one fresh soc-LiveJournal build + 2x BFS under a memory cap and record
per-repetition / per-step time, disk reads (/proc/<pid>/io read_bytes) and major faults.
usage: SOC_DATASET=<soc-live.b> local_bfs_pressure.py <out dir> <test_read_write> <cache fraction or 'none'> [extra flags...]
Other algorithms: pass --alg_app=bfs,sssp:bucket:16:1 as an extra flag (BFS must come first, the cap is
set when it starts); every repetition is reported with its algorithm, per-step detail only for BFS.
The write phase runs uncapped (its anon peak is far above the read phase here). Right before
the algorithms the process is stopped, memory.max is set to anon + 64 MiB + fraction * SST bytes,
and the process continues: the read phase then has that share of the store as page cache.
"""
import json, os, signal, subprocess, sys, threading, time

out, binary, cap = sys.argv[1], sys.argv[2], sys.argv[3]
extra = sys.argv[4:]
os.makedirs(out, exist_ok=True)
flags = [
    "--dataset_name=soc-live", "--thread_num=16", "--memtable_num=4", "--max_subcompactions=4",
    "--reserve_node=4", "--large_vertex=1000", "--migrate_large_vertex=true", "--bucket_only_read=true",
    "--immediate_promotion=true", "--support_mulversion=true", "--release_write_memory=true",
    "--release_sst_pages_interval_ms=0", "--l0_compact_threshold=0", "--directed=true", "--del_rate=0",
    "--shuffle_edge=true", "--LOAD_OLD_DATA=false", "--OPEN_SSTDATA_CACHE=true", "--open_rw_concurrent=false",
    "--get_edges_type=iterator", "--source=0", "--test_times=2", "--read_p=10000",
    "--small_vertex_layer_stats=true", "--release_input_before_algorithms=false",
    "--three_layer_file_compaction=false", "--read_phase_trim_compaction_buffers=true",
    "--read_phase_trim_index_metadata=true",
    "--dataset_path=" + os.environ["SOC_DATASET"], "--alg_app=bfs",
    "--compaction_pick=overlap", "--compaction_pick_l1_every=0",
    f"--db_path={out}/Db", f"--mmap_path={out}/index.mmap", f"--small_vertex_layer_stats_path={out}/stats.jsonl",
] + extra
cmd = ["systemd-run", "--user", "--scope", "-q"]
cmd += ["-p", "MemorySwapMax=0"]
cmd += ["stdbuf", "-oL", "-eL", binary] + flags
env = dict(os.environ, OMP_NUM_THREADS="16")
p = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, env=env, text=True, errors="replace")
pid = p.pid
samples = []  # (t, read_bytes, majflt, file, anon)
stop = False

def cgroup_dir():
    try:
        with open(f"/proc/{pid}/cgroup") as f:
            return "/sys/fs/cgroup" + f.read().strip().split("::", 1)[1]
    except Exception:
        return None

def sampler():
    cg = None
    while not stop:
        try:
            if cg is None or "run-" not in cg:
                cg = cgroup_dir()
            rb = 0
            with open(f"/proc/{pid}/io") as f:
                for line in f:
                    if line.startswith("read_bytes:"):
                        rb = int(line.split()[1])
            with open(f"/proc/{pid}/stat") as f:
                majflt = int(f.read().rsplit(")", 1)[1].split()[9])
            file_b = anon_b = 0
            if cg:
                with open(cg + "/memory.stat") as f:
                    for line in f:
                        k, v = line.split()
                        if k == "file": file_b = int(v)
                        elif k == "anon": anon_b = int(v)
            samples.append((time.monotonic(), rb, majflt, file_b, anon_b))
        except Exception:
            pass
        time.sleep(0.02)

th = threading.Thread(target=sampler, daemon=True)
th.start()
events = []  # (t, kind, value)
applied = None
with open(out + "/test.log", "w") as log:
    for line in p.stdout:
        t = time.monotonic()
        log.write(line)
        s = line.strip()
        if cap != "none" and s.startswith("[BFS_PROJECTION]") and applied is None:
            os.kill(pid, signal.SIGSTOP)
            cg = cgroup_dir()
            anon = 0
            with open(cg + "/memory.stat") as f:
                for l in f:
                    k, v = l.split()
                    if k == "anon": anon = int(v)
            db = out + "/Db"
            sst_bytes = sum(os.path.getsize(os.path.join(db, f)) for f in os.listdir(db) if f.endswith((".sst", ".sst_p")))
            applied = anon + (64 << 20) + int(float(cap) * sst_bytes)
            with open(cg + "/memory.max", "w") as f:
                f.write(str(applied))
            log.write(f"[RUNNER] memory.max={applied} anon={anon} sst_bytes={sst_bytes} fraction={cap}\n")
            os.kill(pid, signal.SIGCONT)
        if s.startswith("step="):
            parts = dict(x.split("=") for x in s.split())
            events.append((t, "step", int(parts["step"]), int(parts.get("activated", parts.get("active_vertices", 0)))))
        elif s.startswith("[PAIRED_RESULT]"):
            events.append((t, "result", json.loads(s.split(" ", 1)[1]), 0))
        elif s.startswith(("[FRONTIER_PREFETCH]", "[SSSP_FRONTIER_PREFETCH]")):
            events.append((t, "prefetch", s, 0))
        elif s.startswith("@bfs:"):
            events.append((t, "bfs_s", float(s.split()[1]), 0))
rc = p.wait()
stop = True
th.join()

def at(t):
    # last sample at or before t
    lo, hi = 0, len(samples) - 1
    while lo < hi:
        mid = (lo + hi + 1) // 2
        if samples[mid][0] <= t: lo = mid
        else: hi = mid - 1
    return samples[lo]

reps, cur = [], None
for i, e in enumerate(events):
    if e[1] == "step":
        if e[2] == 1:
            cur = {"steps": [], "t0": e[0]}
        cur["steps"].append([e[2], e[3], e[0]])
    elif e[1] == "prefetch" and cur is not None:
        cur["prefetch"] = e[2]
    elif e[1] == "result" and cur is not None:
        cur["t1"] = e[0]; cur["result"] = e[2]; reps.append(cur); cur = None
summary = {"exit": rc, "cap": cap, "memory_max": applied, "extra": extra, "reps": []}
for r in reps:
    a, b = at(r["t0"]), at(r["t1"])
    steps = []
    app = r["result"].get("algorithm", "bfs")
    for j, (n, act, t) in enumerate(r["steps"] if app == "bfs" else []):
        t_next = r["steps"][j + 1][2] if j + 1 < len(r["steps"]) else r["t1"]
        sa, sb = at(t), at(t_next)
        steps.append({"step": n, "activated": act, "s": round(t_next - t, 4), "read_mb": round((sb[1] - sa[1]) / 1e6, 2), "majflt": sb[2] - sa[2]})
    summary["reps"].append({
        "app": app, "seconds": round(r["t1"] - r["t0"], 3), "read_gb": round((b[1] - a[1]) / 1e9, 3), "majflt": b[2] - a[2],
        "file_gb_end": round(b[3] / 1e9, 3), "anon_gb_end": round(b[4] / 1e9, 3),
        "sum": r["result"].get("sum"), "hash_xor": r["result"].get("distance_hash_xor"), "reached": r["result"].get("reached"),
        "prefetch": r.get("prefetch"), "steps": steps})
bfs_s = [e[2] for e in events if e[1] == "bfs_s"]
summary["bfs_reported_s"] = bfs_s
def du(path):
    tot = 0
    for root, _, files in os.walk(path):
        for f in files:
            try: tot += os.path.getsize(os.path.join(root, f))
            except OSError: pass
    return tot
sst = sum(os.path.getsize(os.path.join(out, "Db", f)) for f in os.listdir(out + "/Db") if f.endswith(".sst")) if os.path.isdir(out + "/Db") else 0
sstp = sum(os.path.getsize(os.path.join(out, "Db", f)) for f in os.listdir(out + "/Db") if f.endswith(".sst_p")) if os.path.isdir(out + "/Db") else 0
summary["sst_gb"] = round(sst / 1e9, 3); summary["sst_p_gb"] = round(sstp / 1e9, 3); summary["db_gb"] = round(du(out + "/Db") / 1e9, 3)
summary["peak_anon_gb"] = round(max((s[4] for s in samples), default=0) / 1e9, 3)
with open(out + "/summary.json", "w") as f:
    json.dump(summary, f)
line = f"{os.path.basename(out)} exit={rc} cap={cap} sst={summary['sst_gb']}+{summary['sst_p_gb']} GB"
for i, r in enumerate(summary["reps"]):
    line += f" | {r['app']} rep{i+1} {r['seconds']:.2f}s read {r['read_gb']:.2f}GB majflt {r['majflt']} file {r['file_gb_end']:.2f} anon {r['anon_gb_end']:.2f} sum {r['sum']}"
print(line)
# keep disk usage low: the store is not needed after the run
subprocess.run(["rm", "-rf", out + "/Db", out + "/index.mmap"])
