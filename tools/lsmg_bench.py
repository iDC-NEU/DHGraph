"""Shared machinery for the single-machine server runs (read_advice_ab.py,
ablation_run.py): one test_read_write run per systemd unit under the memory
cap, cgroup sampling, line timestamps, per-phase IO accounting and gates.

Standard library only; Python 3.6+.
"""

import fcntl
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import threading
import time

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

# Input: the sorted original it-2004 (/mnt/lsmg/datasets/It-2004/it-2004.txt.b),
# shuffled in the program with --shuffle_edge=true (util/loader.h,
# std::mt19937(0); identical in the DB4, OLD and NEW trees). Inserting the
# sorted order unshuffled gives each small vertex an almost one-layer layout:
# 01-A1 ran it that way and three-layer compaction triggered for 0 vertices.
SORTED_IT2004_SHA256 = "08db3316247a758fe90efb0870b5fbbc13008e9ebad8e6cfe8b1ca9162402d9d"

# 01-A1 / 10-29 configuration, minus paths, alg_app and three-layer flag.
BASE_FLAGS = [
    "--dataset_name=it-2004",
    "--thread_num=16",
    "--memtable_num=4",
    "--max_subcompactions=4",
    "--reserve_node=4",
    "--large_vertex=1000",
    "--migrate_large_vertex=true",
    "--bucket_only_read=true",
    "--immediate_promotion=true",
    "--support_mulversion=true",
    "--release_write_memory=true",
    "--release_sst_pages_interval_ms=0",
    "--l0_compact_threshold=0",
    "--directed=true",
    "--del_rate=0",
    "--shuffle_edge=true",
    "--LOAD_OLD_DATA=false",
    "--OPEN_SSTDATA_CACHE=true",
    "--open_rw_concurrent=false",
    "--get_edges_type=iterator",
    "--source=0",
    "--test_times=2",
    "--read_p=10000",
    "--small_vertex_layer_stats=true",
    "--release_input_before_algorithms=false",
]

# Reference results for it-2004, source 0 (spec section 2).
EXPECTED_DIGESTS = {
    "bfs": (41270088, 969814028, 5964088847686350930, 10248746526637675334),
    "sssp": (41270088, 23618880166, 10271992575714665835, 12680914019256894645),
}
# Deterministic SSSP work for bucket width 16.
EXPECTED_SSSP16 = {"rounds": 781, "vertex_visits": 42473972,
                   "scanned_edges": 1232171921}

CGROUP_FILES = ["memory.current", "memory.stat", "memory.events", "io.stat",
                "cpu.stat"]


# ----------------------------------------------------------------- helpers

def log(msg):
    print(time.strftime("%H:%M:%S"), msg, flush=True)


def sh(cmd, check=True, **kw):
    return subprocess.run(cmd, check=check, stdout=subprocess.PIPE,
                          stderr=subprocess.STDOUT, universal_newlines=True, **kw)


def read_text(path):
    try:
        with open(path) as f:
            return f.read()
    except OSError as e:
        return {"error": str(e)}


def write_json(path, obj):
    tmp = path + ".tmp"
    with open(tmp, "w") as f:
        json.dump(obj, f, indent=2, sort_keys=True)
    os.replace(tmp, path)


def load_json(path, default=None):
    try:
        with open(path) as f:
            return json.load(f)
    except (OSError, ValueError):
        return default


def boot_id():
    return read_text("/proc/sys/kernel/random/boot_id").strip()


def sha256_file(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 24), b""):
            h.update(chunk)
    return h.hexdigest()


def kv(text):
    out = {}
    if not isinstance(text, str):
        return out
    for line in text.strip().split("\n"):
        parts = line.split()
        if len(parts) == 2:
            try:
                out[parts[0]] = int(parts[1])
            except ValueError:
                pass
    return out


def io_totals(text):
    """Sum rbytes/rios/wbytes over every device line of io.stat."""
    tot = {"rbytes": 0, "rios": 0, "wbytes": 0, "wios": 0}
    if not isinstance(text, str):
        return tot
    for line in text.strip().split("\n"):
        for key in tot:
            m = re.search(r"\b%s=(\d+)" % key, line)
            if m:
                tot[key] += int(m.group(1))
    return tot


def block_device_of(path):
    """Whole-disk name (e.g. vdb) holding path, or None."""
    try:
        src = sh(["findmnt", "-no", "SOURCE", "-T", path]).stdout.strip()
        name = os.path.basename(src)
        parent = sh(["lsblk", "-no", "PKNAME", src], check=False).stdout.strip()
        return parent.split("\n")[0] if parent else name
    except (OSError, subprocess.CalledProcessError):
        return None


def disk_info(dev):
    info = {"device": dev}
    if not dev:
        return info
    q = "/sys/block/%s/queue/" % dev
    for name in ["read_ahead_kb", "scheduler", "nr_requests", "rotational",
                 "max_sectors_kb", "logical_block_size"]:
        v = read_text(q + name)
        info[name] = v.strip() if isinstance(v, str) else v
    model = read_text("/sys/block/%s/device/model" % dev)
    info["model"] = model.strip() if isinstance(model, str) else None
    return info


def git(path, *argv):
    # Runs as root on a checkout another user owns: skip git's ownership check
    # for this one command instead of changing the global config.
    return sh(["git", "-c", "safe.directory=*", "-C", path] + list(argv)).stdout.strip()


def git_state(path):
    try:
        return {"head": git(path, "rev-parse", "HEAD"),
                "dirty": git(path, "status", "--porcelain")}
    except (OSError, subprocess.CalledProcessError) as e:
        return {"error": getattr(e, "stdout", None) or str(e)}


def host_info(work):
    info = {"boot_id": boot_id(), "uname": " ".join(os.uname()),
            "nproc": os.cpu_count()}
    mem = kv(read_text("/proc/meminfo").replace(":", "").replace(" kB", ""))
    info["mem_total_gb"] = round(mem.get("MemTotal", 0) / 1024 / 1024, 2)
    cpu = read_text("/proc/cpuinfo")
    m = re.search(r"model name\s*:\s*(.*)", cpu if isinstance(cpu, str) else "")
    info["cpu_model"] = m.group(1).strip() if m else None
    info["disk"] = disk_info(block_device_of(work))
    return info


def check_dataset(path, work, expected):
    """Hash the input once per (path, size, mtime); exit on a mismatch."""
    st = os.stat(path)
    key = {"path": os.path.abspath(path), "size": st.st_size, "mtime": st.st_mtime}
    cache_path = os.path.join(work, "dataset.json")
    cached = load_json(cache_path, {})
    if {k: cached.get(k) for k in key} != key:
        log("hashing %s (%.1f GB)" % (path, st.st_size / 1e9))
        cached = dict(key, sha256=sha256_file(path))
        write_json(cache_path, cached)
    if expected and cached["sha256"] != expected:
        sys.exit("dataset %s has SHA256 %s, expected %s (the sorted original it-2004, "
                 "shuffled in the program); pass --dataset-sha256 '' only if you mean "
                 "to run another input"
                 % (path, cached["sha256"], expected))
    return cached


class BenchmarkLock(object):
    """The spec's /mnt/lsmg/.benchmark.lock: timed runs never overlap."""

    def __init__(self, path):
        self.path, self.f = path, None

    def __enter__(self):
        if self.path:
            os.makedirs(os.path.dirname(self.path) or ".", exist_ok=True)
            self.f = open(self.path, "a")
            try:
                fcntl.flock(self.f, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except OSError:
                sys.exit("another benchmark holds %s" % self.path)
        return self

    def __exit__(self, *exc):
        if self.f:
            fcntl.flock(self.f, fcntl.LOCK_UN)
            self.f.close()


def check_root():
    if os.geteuid() != 0:
        sys.exit("run as root (systemd system units, drop_caches)")
    if not os.path.exists("/sys/fs/cgroup/cgroup.controllers"):
        sys.exit("cgroup v2 is required")


# ----------------------------------------------------------------- one run

class Sampler(threading.Thread):
    def __init__(self, cgroup, out_path, interval):
        super().__init__(daemon=True)
        self.cgroup, self.out_path, self.interval = cgroup, out_path, interval
        self.stop = threading.Event()

    def snapshot(self):
        snap = {"timestamp": time.time(), "monotonic": time.monotonic()}
        for name in CGROUP_FILES:
            snap[name] = read_text(os.path.join(self.cgroup, name))
        return snap

    def run(self):
        with open(self.out_path, "a") as out:
            while not self.stop.is_set():
                if os.path.isdir(self.cgroup):
                    out.write(json.dumps(self.snapshot()) + "\n")
                    out.flush()
                self.stop.wait(self.interval)


def cgroup_of(unit, timeout=30):
    deadline = time.time() + timeout
    while time.time() < deadline:
        r = sh(["systemctl", "show", "-p", "ControlGroup", "--value", unit], check=False)
        cg = r.stdout.strip()
        if cg:
            return "/sys/fs/cgroup" + cg
        time.sleep(0.2)
    return None


def drop_caches():
    subprocess.run(["sync"], check=False)
    try:
        with open("/proc/sys/vm/drop_caches", "w") as f:
            f.write("3")
        return True
    except OSError:
        return False


def set_aside(cdir, kind):
    """Move a previous attempt to <work>/<kind>/<name>-<time> (spec 0.1)."""
    dst_dir = os.path.join(os.path.dirname(cdir), kind)
    os.makedirs(dst_dir, exist_ok=True)
    dst = os.path.join(dst_dir, "%s-%d" % (os.path.basename(cdir), int(time.time())))
    os.rename(cdir, dst)
    log("previous attempt of %s moved to %s" % (os.path.basename(cdir), dst))


def run_unit(args, cdir, binary, flags, meta, pre=None, post=None, gate_fn=None):
    """Run binary+flags once in a fresh systemd unit with a fresh store under
    cdir/store, then gate_fn(cdir) -> [errors] on its output.

    A previous attempt: completed -> skipped; preempted (or left "running"
    by an earlier boot) -> moved to preempted/ and rerun; failed, timeout or
    "running" in this boot -> stop, unless args.retry_failed (the user's
    call), which moves it to failed/ first. The store is deleted only when
    the run completed and passed its gates; otherwise it stays for
    inspection. pre/post run around the unit (post also on failure). Uses
    args.memory_max, cpus, timeout, sample_interval, keep_db, after_case,
    retry_failed."""
    name = os.path.basename(cdir)
    status_path = os.path.join(cdir, "status.json")
    status = load_json(status_path, {})
    if status.get("state") == "completed":
        log("skip %s (completed)" % name)
        return status
    if os.path.isdir(cdir):
        state = status.get("state")
        if state == "preempted" or (state == "running" and
                                    status.get("start_boot_id") != boot_id()):
            set_aside(cdir, "preempted")
        elif getattr(args, "retry_failed", False):
            set_aside(cdir, "failed")
        else:
            sys.exit("%s ended as %r%s; its data and store are kept in %s. Whether to rerun "
                     "it is the user's call: report it, and rerun with --retry-failed only "
                     "when told to." % (name, state, " (%s)" % status.get("failure")
                                        if status.get("failure") else "", cdir))
    os.makedirs(cdir)
    db_root = os.path.join(cdir, "store")
    os.makedirs(os.path.join(db_root, "tmp"))

    flags = list(flags) + [
        "--db_path=" + os.path.join(db_root, "Db"),
        "--mmap_path=" + os.path.join(db_root, "index.mmap"),
        "--small_vertex_layer_stats_path=" + os.path.join(cdir, "stats.jsonl"),
    ]
    unit = "lsmg-%s-%d" % (re.sub(r"[^A-Za-z0-9_.-]", "-", name), int(time.time()))
    inner = [binary] + flags
    if shutil.which("stdbuf"):
        inner = ["stdbuf", "-oL", "-eL"] + inner  # line timestamps = phase clocks
    if os.path.exists("/usr/bin/time"):
        inner = ["/usr/bin/time", "-v", "-o", os.path.join(cdir, "time.txt")] + inner
    cmd = ["systemd-run", "--unit=" + unit, "--wait", "--pipe", "--collect",
           "-p", "MemoryMax=" + args.memory_max, "-p", "MemorySwapMax=0",
           "-p", "CPUQuota=%d%%" % (100 * args.cpus),
           "-p", "AllowedCPUs=0-%d" % (args.cpus - 1),
           "-p", "LimitNOFILE=65536",
           "-p", "MemoryAccounting=yes", "-p", "IOAccounting=yes",
           "-p", "CPUAccounting=yes",
           "-p", "RuntimeMaxSec=%d" % args.timeout,
           "-p", "WorkingDirectory=" + db_root,
           "-p", "Environment=TMPDIR=" + os.path.join(db_root, "tmp"),
           "-p", "Environment=OMP_NUM_THREADS=%d" % args.cpus] + inner
    write_json(os.path.join(cdir, "command.json"),
               {"case": meta, "argv": inner, "systemd_argv": cmd, "unit": unit})

    if pre:
        pre()
    status = {"state": "running", "case": meta, "unit": unit,
              "dropped_caches": drop_caches(), "start_boot_id": boot_id(),
              "start": time.time(),
              "disk": disk_info(block_device_of(cdir))}
    write_json(status_path, status)
    log("start %s (%s)" % (name, unit))
    sampler = None
    rc = -1
    try:
        with open(os.path.join(cdir, "test.log"), "w") as tlog, \
             open(os.path.join(cdir, "timeline.jsonl"), "w") as tl:
            proc = subprocess.Popen(cmd, stdout=subprocess.PIPE,
                                    stderr=subprocess.STDOUT,
                                    universal_newlines=True, errors="replace")
            cg = cgroup_of(unit)
            if cg:
                with open(os.path.join(cdir, "cgroup-path.txt"), "w") as f:
                    f.write(cg)
                sampler = Sampler(cg, os.path.join(cdir, "resources.jsonl"),
                                  args.sample_interval)
                sampler.start()
            for line in proc.stdout:
                now = time.time()
                tlog.write(line)
                tl.write(json.dumps({"timestamp": now, "line": line.rstrip("\n")}) + "\n")
                if re.search(r"Run |run_time=|POINT_RESULT|@Write total|"
                             r"THREE_LAYER_FILE_COMPACTION|@sst_read_advice", line):
                    log("  %s: %s" % (name, line.strip()[:100]))
                    tlog.flush()
                    tl.flush()
            rc = proc.wait()
    finally:
        if sampler:
            sampler.stop.set()
            sampler.join()
        if post:
            post()

    status.update({"end": time.time(), "exit_code": rc, "end_boot_id": boot_id()})
    status["wall_seconds"] = status["end"] - status["start"]
    if status["start_boot_id"] != status["end_boot_id"]:
        status["state"] = "preempted"
        status["preemption_evidence"] = "boot_id changed"
    elif rc == 0:
        status["state"] = "completed"
    elif status["wall_seconds"] >= args.timeout - 5:  # RuntimeMaxSec killed it
        status["state"] = "timeout"
    else:
        status["state"] = "failed"
        status["failure"] = "exit code %d" % rc
    if status["state"] == "completed" and gate_fn:
        errs = gate_fn(cdir)
        status["gate_errors"] = errs
        if errs:
            status["state"] = "failed"
            status["failure"] = "gates"
    write_json(status_path, status)
    log("end %s: %s exit=%d wall=%.0fs" % (name, status["state"], rc,
                                          status["wall_seconds"]))
    for e in status.get("gate_errors") or []:
        log("  gate: " + e)
    if status["state"] == "completed" and not args.keep_db:
        shutil.rmtree(db_root, ignore_errors=True)
    elif status["state"] != "completed":
        log("store kept at %s" % db_root)
    if getattr(args, "after_case", None):
        # e.g. copying the case directory off the spot instance (spec 0.1).
        r = subprocess.run(args.after_case + " " + cdir, shell=True)
        status["after_case_exit"] = r.returncode
        write_json(status_path, status)
        if r.returncode != 0:
            sys.exit("--after-case failed for %s (exit %d); not starting the next run"
                     % (name, r.returncode))
    return status


# ----------------------------------------------------------------- parsing

def load_case(cdir):
    tl = [json.loads(l) for l in open(os.path.join(cdir, "timeline.jsonl"),
                                       errors="replace") if l.strip()]
    res = []
    rpath = os.path.join(cdir, "resources.jsonl")
    if os.path.exists(rpath):
        with open(rpath) as f:
            for l in f:
                if not l.strip():
                    continue
                r = json.loads(l)
                ms = kv(r.get("memory.stat"))
                io = io_totals(r.get("io.stat"))
                cpu = kv(r.get("cpu.stat"))
                ev = kv(r.get("memory.events"))
                res.append({
                    "t": r["timestamp"], "rbytes": io["rbytes"], "rios": io["rios"],
                    "wbytes": io["wbytes"],
                    "refault": ms.get("workingset_refault_file",
                                      ms.get("workingset_refault", 0)),
                    "majflt": ms.get("pgmajfault", 0), "pgscan": ms.get("pgscan", 0),
                    "user": cpu.get("user_usec", 0), "sys": cpu.get("system_usec", 0),
                    "file": ms.get("file", 0), "anon": ms.get("anon", 0),
                    "max_events": ev.get("max", 0), "oom_kill": ev.get("oom_kill", 0)})
    return tl, res


def at(res, ts):
    """Cumulative counters at ts, linearly interpolated between samples."""
    if ts <= res[0]["t"]:
        return res[0]
    for a, b in zip(res, res[1:]):
        if a["t"] <= ts <= b["t"]:
            f = (ts - a["t"]) / max(b["t"] - a["t"], 1e-9)
            return {k: (a[k] + f * (b[k] - a[k])) for k in a}
    return res[-1]


def phases(tl):
    """[(name, start, end)] from the driver's output lines."""
    out, alg, rep, start, pstart = [], None, 0, None, None
    first_alg = None
    for e in tl:
        line, ts = e["line"], e["timestamp"]
        m = re.match(r"-+Run (\S+?)-+$", line.strip())
        if m:
            alg, rep, start = m.group(1), 0, ts
            if first_alg is None:
                first_alg = ts
                out.append(("load+write", tl[0]["timestamp"], ts))
        elif "run_time=" in line and alg:
            out.append(("%s#%d" % (alg, rep), start, ts))
            rep, start = rep + 1, ts
        elif line.startswith("[POINT_BEGIN]"):
            alg, pstart = None, ts
        elif line.startswith("[POINT_RESULT]") and pstart is not None:
            out.append(("point", pstart, ts))
    return out


def phase_stats(res, name, t0, t1):
    a, b = at(res, t0), at(res, t1)
    dt = max(t1 - t0, 1e-9)
    rb, ri, mj = b["rbytes"] - a["rbytes"], b["rios"] - a["rios"], b["majflt"] - a["majflt"]
    rates = [(y["rbytes"] - x["rbytes"]) / max(y["t"] - x["t"], 1e-9) / 1e6
             for x, y in zip(res, res[1:]) if x["t"] >= t0 and y["t"] <= t1]
    rates.sort()
    pct = lambda p: rates[min(len(rates) - 1, int(p * len(rates)))] if rates else None
    return {"phase": name, "seconds": dt, "read_gb": rb / 1e9, "read_ios_m": ri / 1e6,
            "write_gb": (b["wbytes"] - a["wbytes"]) / 1e9,
            "kb_per_io": rb / max(ri, 1) / 1e3,
            "refault_gb": (b["refault"] - a["refault"]) * 4096 / 1e9,
            "major_faults": mj, "kb_per_major_fault": rb / max(mj, 1) / 1e3,
            "user_cores": (b["user"] - a["user"]) / 1e6 / dt,
            "sys_cores": (b["sys"] - a["sys"]) / 1e6 / dt,
            "read_mb_s_p50": pct(0.5), "read_mb_s_p90": pct(0.9),
            "page_cache_gb": b["file"] / 1e9, "anon_gb": b["anon"] / 1e9}


def tagged(tl, tag):
    out = []
    for e in tl:
        if e["line"].startswith(tag):
            try:
                out.append(json.loads(e["line"][len(tag):].strip()))
            except ValueError:
                pass
    return out


WRITE_METRICS = {
    "write_phase1_s": r"@Write phase1 time\(sec\): ([0-9.]+)",
    "write_phase2_s": r"@Write phase2 time\(sec\): ([0-9.]+)",
    "delta_compaction_s": r"@Delta compaction time\(sec\): ([0-9.]+)",
    "write_total_s": r"@Write total time\(sec\): ([0-9.]+)",
    "final_maintenance_s": r"@Final maintenance time\(sec\): ([0-9.]+)",
    "sst_gb": r"@total_sst_data_size\(GB\): ([0-9.]+)",
}


def layer_summary(stats):
    """Share of small vertices / indexed records on >= 3 effective layers."""
    if not stats:
        return None
    rows = stats.get("by_layer_count") or []
    nonempty = stats.get("nonempty_small_vertices") or 0
    records = stats.get("indexed_records") or 0
    v3 = sum(r.get("vertices", 0) for r in rows if r.get("layers", 0) >= 3)
    r3 = sum(r.get("indexed_records", 0) for r in rows if r.get("layers", 0) >= 3)
    mean = (sum(r.get("layers", 0) * r.get("vertices", 0) for r in rows) / nonempty
            if nonempty else None)
    return {"vertices_ge3": v3, "vertex_frac_ge3": v3 / nonempty if nonempty else None,
            "records_ge3": r3, "record_frac_ge3": r3 / records if records else None,
            "mean_layers_nonempty": mean, "sst_files_L1_to_L4": stats.get("sst_files_L1_to_L4")}


def timeline_summary(rows):
    """Write-phase means of [SMALL_VERTEX_LAYER_TIMELINE] samples (time-weighted
    by equal sampling intervals); the last sample is the state at write end."""
    if not rows:
        return None
    def mean(k):
        xs = [r[k] for r in rows if r.get(k) is not None]
        return sum(xs) / len(xs) if xs else None
    return {"samples": len(rows), "ge3_fraction_mean": mean("ge3_fraction"),
            "mean_layers_mean": mean("mean_layers"),
            "ge3_fraction_last": rows[-1].get("ge3_fraction"),
            "mean_layers_last": rows[-1].get("mean_layers")}


def case_summary(cdir):
    tl, res = load_case(cdir)
    status = load_json(os.path.join(cdir, "status.json"), {})
    s = {"dir": os.path.basename(cdir), "state": status.get("state"),
         "exit_code": status.get("exit_code"), "case": status.get("case") or {},
         "disk": status.get("disk"), "wall_seconds": status.get("wall_seconds"),
         "phases": [phase_stats(res, *p) for p in phases(tl)] if res else [],
         "paired": tagged(tl, "[PAIRED_RESULT]"),
         "sssp_work": tagged(tl, "[SSSP_WORK]"),
         "point": tagged(tl, "[POINT_RESULT]"),
         "three_layer": (tagged(tl, "[THREE_LAYER_FILE_COMPACTION]") or [None])[0],
         "online_three_layer": (tagged(tl, "[THREE_LAYER_ONLINE_SUMMARY]") or [None])[0],
         "layer_timeline": timeline_summary(tagged(tl, "[SMALL_VERTEX_LAYER_TIMELINE]")),
         "oom_kill": res[-1]["oom_kill"] if res else None,
         "shuffled": any(e["line"].strip() == "shuffle_edge..." for e in tl),
         "input_resident": any("@input graphdata kept resident" in e["line"] for e in tl),
         "input_released": any("@release graphdata done" in e["line"] for e in tl)}
    layers = {x.get("tag"): x for x in tagged(tl, "[SMALL_VERTEX_LAYER_STATS]")}
    s["layers_before_algorithms"] = layer_summary(layers.get("before_algorithms"))
    s["layers_after_writes"] = layer_summary(
        layers.get("before_three_layer_compaction") or
        layers.get("after_writes_before_large_migration"))
    times, write = {}, {}
    for e in tl:
        # "  @bfs: 26.1" / "  @sssp:bucket:16:1: 110.1", not "@bfs_iter_created: ..."
        m = re.match(r"\s*@(bfs|sssp:bucket:\d+:\d): ([0-9.]+)$", e["line"])
        if m:
            times[m.group(1)] = float(m.group(2))
        for key, pat in WRITE_METRICS.items():
            m = re.search(pat, e["line"])
            if m:
                write[key] = float(m.group(1))
    s["alg_avg_seconds"] = times
    s["write"] = write
    t = read_text(os.path.join(cdir, "time.txt"))
    m = re.search(r"Maximum resident set size \(kbytes\): (\d+)", t if isinstance(t, str) else "")
    s["peak_rss_gb"] = int(m.group(1)) / 1024 / 1024 if m else None
    return s


def expected_outputs(test_times, sssp_widths):
    """What one run must print: test_times results per algorithm token."""
    return {"bfs": test_times, "sssp": test_times * len(sssp_widths),
            "sssp_work": test_times * len(sssp_widths), "point": 1}


def gates(cases, reference=True, check_state=True):
    """Exit status, OOM, complete outputs, input handling, digests (equal
    everywhere and, with reference, equal to the it-2004 reference), width-16
    SSSP work, three-layer trigger, point queries."""
    errors = []
    ref = {}
    for c in cases:
        if check_state and c["state"] != "completed":
            errors.append("%s: state %s exit %s" % (c["dir"], c["state"], c["exit_code"]))
        if c["oom_kill"]:
            errors.append("%s: oom_kill %s" % (c["dir"], c["oom_kill"]))
        # Every expected result line must be there: a missing line must not
        # pass as "no mismatch".
        expect = c["case"].get("expect") or {}
        got = {"bfs": sum(p.get("algorithm") == "bfs" for p in c["paired"]),
               "sssp": sum(p.get("algorithm") == "sssp" for p in c["paired"]),
               "sssp_work": len(c["sssp_work"]), "point": len(c["point"])}
        for k, n in expect.items():
            if got.get(k) != n:
                errors.append("%s: %d %s result lines, expected %d"
                              % (c["dir"], got.get(k, 0), k, n))
        if expect and not c["alg_avg_seconds"]:
            errors.append("%s: no algorithm timing lines" % c["dir"])
        if c["case"].get("shuffle", True) and not c["shuffled"]:
            errors.append("%s: the input was not shuffled in the program" % c["dir"])
        if not c["input_resident"] or c["input_released"]:
            errors.append("%s: input not kept resident during the algorithms" % c["dir"])
        if c["case"].get("online"):
            o = c["online_three_layer"]
            if o is None:
                errors.append("%s: online three-layer is on but printed no summary" % c["dir"])
            elif reference and not o.get("jobs"):
                errors.append("%s: no online three-layer job ran during the writes" % c["dir"])
        if c["case"].get("three_layer") and not c["case"].get("online"):
            t = c["three_layer"]
            if t is None:
                errors.append("%s: three-layer compaction is on but did not report" % c["dir"])
            elif reference and not t.get("trigger_vertices"):
                errors.append("%s: three-layer compaction triggered for 0 vertices "
                              "(input order?)" % c["dir"])
        for w in c["sssp_work"]:
            if w.get("bucket_width") == 16 and reference:
                for k, v in EXPECTED_SSSP16.items():
                    if w.get(k) != v:
                        errors.append("%s: sssp width 16 %s=%s, expected %s"
                                      % (c["dir"], k, w.get(k), v))
        # Distances are exact, so every repetition, case and SSSP bucket width
        # must produce the same digest per algorithm.
        for i, p in enumerate(c["paired"]):
            key = p.get("algorithm")
            digest = (p.get("reached"), p.get("sum"), p.get("distance_hash_xor"),
                      p.get("distance_hash_sum"))
            if reference and key in EXPECTED_DIGESTS and digest != EXPECTED_DIGESTS[key]:
                errors.append("%s: %s result #%d differs from the it-2004 reference"
                              % (c["dir"], key, i))
            if key in ref and ref[key][0] != digest:
                errors.append("%s: %s result #%d differs from %s"
                              % (c["dir"], key, i, ref[key][1]))
            ref.setdefault(key, (digest, c["dir"]))
        if c["state"] == "completed" and not c["point"]:
            errors.append("%s: no [POINT_RESULT]" % c["dir"])
        for p in c["point"]:
            if p.get("errors"):
                errors.append("%s: %s point query errors" % (c["dir"], p["errors"]))
            if "point" in ref and ref["point"][0] != p.get("query_hash"):
                errors.append("%s: point query_hash differs from %s"
                              % (c["dir"], ref["point"][1]))
            ref.setdefault("point", (p.get("query_hash"), c["dir"]))
    return errors


def case_gate(cdir, reference):
    """Gate errors of the run in cdir alone, also checked against the earlier
    completed runs of the same work dir (digests, point query hash)."""
    work, name = os.path.dirname(cdir), os.path.basename(cdir)
    prev = [case_summary(os.path.join(work, d)) for d in case_dirs(work) if d != name]
    prev = [c for c in prev if c["state"] == "completed"]
    errs = gates(prev + [case_summary(cdir)], reference, check_state=False)
    return [e for e in errs if e.startswith(name + ":")]


def case_dirs(work):
    return sorted(d for d in os.listdir(work)
                  if re.match(r"\d\d-", d) and ".incomplete" not in d
                  and os.path.exists(os.path.join(work, d, "timeline.jsonl")))


def fmt(v, nd=1):
    return "-" if v is None else ("%.*f" % (nd, v))


def phase_table(cases):
    md = ["| case | phase | s | read GB | refault GB | IOs (M) | KB/IO | KB/major fault "
          "| MB/s p50 | MB/s p90 | user cores | sys cores | cache GB |",
          "|---" * 13 + "|"]
    for c in cases:
        for p in c["phases"]:
            md.append("| %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s |" % (
                c["dir"], p["phase"], fmt(p["seconds"]), fmt(p["read_gb"]),
                fmt(p["refault_gb"]), fmt(p["read_ios_m"], 2), fmt(p["kb_per_io"]),
                fmt(p["kb_per_major_fault"], 0), fmt(p["read_mb_s_p50"], 0),
                fmt(p["read_mb_s_p90"], 0), fmt(p["user_cores"]), fmt(p["sys_cores"]),
                fmt(p["page_cache_gb"])))
    return md


def sssp_table(cases):
    md = ["| case | width | rounds | visits | scanned edges | relax ms | relax max/avg |",
          "|---" * 7 + "|"]
    for c in cases:
        for w in c["sssp_work"]:
            avg = w.get("relax_thread_avg_ms") or 0
            md.append("| %s | %s | %s | %s | %s | %s | %s |" % (
                c["dir"], w.get("bucket_width"), w.get("rounds"), w.get("vertex_visits"),
                w.get("scanned_edges"), fmt(w.get("relax_ms"), 0),
                fmt(w.get("relax_thread_max_ms", 0) / avg if avg else None, 2)))
    return md
