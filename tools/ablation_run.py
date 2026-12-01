#!/usr/bin/env python3
"""2x2 ablation on it-2004 under the 34G cap: storage code {DB4/OLD, NEW} x
small-vertex three-layer whole-file compaction {off, on}.

  D   DB4 (db4-optimized + overlay), three-layer off        baseline
  O3  OLD (strategy-optimized + overlay), three-layer on    10-29 strategy
  N   NEW (this checkout), three-layer off
  N3  NEW, three-layer on                                   paper config
  O   OLD, three-layer off (optional control: same code as DB4 plus the
      flag-gated compaction and its diagnostics, so it should match D)

DB4 -> OLD is three commits (layer diagnostics, the three-layer compaction,
its validation); OLD -> NEW is the read-path work. All trees share app/sssp.h
and the driver's run_app (through docs/measurement/old-overlay.patch),
app/bfs.h, util/loader.h and load_data, which prepare checks, and all keep
the default kernel read-ahead (OLD/DB4 have no --sst_read_advice).

Steps (as root, inside tmux; see docs/measurement/ablation_20261104.md):

  python3 tools/ablation_run.py prepare --package <sssp-comparison-20261103> \
      --dataset /mnt/lsmg/datasets/It-2004/it-2004.txt.b --work <work>
  python3 tools/ablation_run.py run --work <work>
  python3 tools/ablation_run.py summarize <work>
  python3 tools/ablation_run.py samedb --work <work> [--writer N3 --readers db4,new]

`samedb` writes one store with --writer and lets each reader binary reopen an
untouched copy of it, so readers differ only in their read path (see below).

The input is the sorted original; every tree shuffles it in the program
(--shuffle_edge=true, std::mt19937(0) in the shared util/loader.h).

`prepare` freezes NEW's commit, the overlay and the three binaries in
<work>/env.json; `run` refuses to start if any of them changed. Each run is
gated as soon as it ends; a failure stops the matrix and keeps that run's
store. `run` is resumable: completed runs are skipped and a preempted run is
redone; a failed run is redone only with --retry-failed.
"""

import argparse
import hashlib
import json
import os
import re
import shutil
import statistics
import subprocess
import sys

import lsmg_bench as lb

CONFIGS = {
    "D": {"tree": "db4", "three_layer": False, "label": "DB4, three-layer off (baseline)"},
    "O": {"tree": "old", "three_layer": False, "label": "OLD, three-layer off (control)"},
    "O3": {"tree": "old", "three_layer": True, "label": "OLD + three-layer (10-29 strategy)"},
    "N": {"tree": "new", "three_layer": False, "label": "NEW, three-layer off"},
    # NEW from zjh-SVdemo-8 on: --three_layer_target picks L4 ("bottom", the
    # 10-28 experiment and OLD's only behavior) or the deepest occupied level.
    "N3": {"tree": "new", "three_layer": True, "target": "bottom",
           "label": "NEW + write-end three-layer pass into L4"},
    "N3o": {"tree": "new", "three_layer": True, "online": True, "target": "bottom",
            "label": "NEW + online jobs + write-end pass, into L4"},
    # --three_layer_merge: two = a vertex's two deepest levels (L2+L3 -> L3),
    # all = every level it occupies.
    "N3d": {"tree": "new", "three_layer": True, "target": "deepest", "merge": "two",
            "label": "NEW + write-end pass, two deepest levels (idle-time pass)"},
    "N3da": {"tree": "new", "three_layer": True, "target": "deepest", "merge": "all",
             "label": "NEW + write-end pass, all levels into the deepest"},
    # Nod/Noda/N3od keep the 11-04 online semantics (round-robin scan of 1/64 of
    # the vertices per cycle); the defaults moved to dirty-range triggers.
    "Nod": {"tree": "new", "three_layer": False, "online": True, "target": "deepest",
            "merge": "two", "trigger": "scan", "windows": 64,
            "label": "NEW + online jobs, two deepest levels, no write-end pass"},
    "Noda": {"tree": "new", "three_layer": False, "online": True, "target": "deepest",
             "merge": "all", "trigger": "scan", "windows": 64,
             "label": "NEW + online jobs, all levels into the deepest, no write-end pass"},
    "N3od": {"tree": "new", "three_layer": True, "online": True, "target": "deepest",
             "merge": "two", "trigger": "scan", "windows": 64,
             "label": "NEW + online jobs + write-end pass, two deepest levels"},
    # borrow = merge the two deepest levels as whole files and read only the
    # candidates' slices of the level above (L1 is not rewritten; the next
    # L0->L1 drops its stale copies). dirty = jobs start from the key ranges
    # the last L1->L2 steps wrote that overlap the deepest level.
    "Nob": {"tree": "new", "three_layer": False, "online": True, "target": "deepest",
            "merge": "borrow", "trigger": "dirty",
            "label": "NEW + online borrow jobs on dirty ranges, no write-end pass (main)"},
    # ahead = jobs look at the L1 files the next L1->L2 steps will take, where
    # L1 data has built up the longest, and take every L2 file of that range.
    "Noa": {"tree": "new", "three_layer": False, "online": True, "target": "deepest",
            "merge": "borrow", "trigger": "ahead",
            "label": "NEW + online borrow jobs ahead of the L1 pointer, no write-end pass"},
    # Overlap picks: ordinary compaction takes the file with the most next-level
    # data. Np only on L2->L3, Np3 also on every 3rd L1->L2 step. N0 is the same
    # binary with the pointer. No online job, no write-end pass in any of them.
    "N0": {"tree": "new", "three_layer": False, "pick": "pointer", "cleanup": True,
           "label": "NEW, pointer picks, read-phase memory cleanup"},
    "Np": {"tree": "new", "three_layer": False, "pick": "overlap", "cleanup": True,
           "label": "NEW, overlap picks on L2->L3"},
    "Np3": {"tree": "new", "three_layer": False, "pick": "overlap", "pick_l1_every": 3,
            "cleanup": True, "label": "NEW, overlap picks on L2->L3 and every 3rd L1->L2"},
    # Same as N0 and Np, plus a dump of the layout and BFS distances after the
    # last BFS (--bfs_layout_dump_dir, into the run directory) for an offline
    # cache-policy replay with tools/bfs_cache_sim.cpp. Timings are not used.
    "N0d": {"tree": "new", "three_layer": False, "pick": "pointer", "cleanup": True, "dump": True,
            "label": "NEW, pointer picks, layout dump"},
    "Npd": {"tree": "new", "three_layer": False, "pick": "overlap", "cleanup": True, "dump": True,
            "label": "NEW, overlap picks on L2->L3, layout dump"},
    # Read path only, layout as Np. f = --frontier_prefetch (BFS and SSSP
    # request the edge bodies of the frontier ahead of each thread; SSSP also
    # the property pages with the weights; before zjh-SVdemo-9 BFS only),
    # r = --sst_read_advice=random (no kernel read-around on faults). Npr shows
    # what stopping the over-read alone does, Npf the prefetch alone, Nprf
    # both. Npfe is Npf without the SSSP property step; Npfg joins SSSP page
    # runs up to 64 KiB apart like BFS (default 0).
    "Npf": {"tree": "new", "three_layer": False, "pick": "overlap", "cleanup": True,
            "prefetch": True, "label": "Np + frontier prefetch (BFS, SSSP with weights)"},
    "Npfe": {"tree": "new", "three_layer": False, "pick": "overlap", "cleanup": True,
             "prefetch": True, "prefetch_properties": False,
             "label": "Np + frontier prefetch, edge bodies only"},
    "Npfg": {"tree": "new", "three_layer": False, "pick": "overlap", "cleanup": True,
             "prefetch": True, "sssp_gap_kb": 64,
             "label": "Np + frontier prefetch, SSSP joins runs up to 64 KiB apart"},
    "Npr": {"tree": "new", "three_layer": False, "pick": "overlap", "cleanup": True,
            "advice": "random", "label": "Np + SST read advice random"},
    "Nprf": {"tree": "new", "three_layer": False, "pick": "overlap", "cleanup": True,
             "advice": "random", "prefetch": True,
             "label": "Np + SST read advice random + frontier prefetch (BFS, SSSP with weights)"},
    "N3b": {"tree": "new", "three_layer": True, "target": "deepest", "merge": "borrow",
            "label": "NEW + write-end borrow pass (idle-time pass)"},
}
DEFAULT_CONFIGS = ["D", "O3", "N", "N3"]
ALG_APP = "bfs,sssp:bucket:16:1"
BFS_REPS = 2  # --test_times in lb.BASE_FLAGS
OVERLAY = os.path.join(lb.REPO, "docs", "measurement", "old-overlay.patch")
OLD_BASE = "ca08ed13f4b0ffff38c4b6b9c164e7c7342a92f3"

# (a, b, what b - a isolates), all on medians.
EFFECTS = [
    ("D", "O3", "three-layer compaction, old code"),
    ("N", "N3", "three-layer compaction, new code"),
    ("D", "N", "read-path work (NEW code), three-layer off"),
    ("O3", "N3", "read-path work (NEW code), three-layer on"),
    ("D", "N3", "total: paper config vs DB4"),
    ("N3", "N3o", "online jobs during writes vs one sealed pass (L4)"),
    ("N3", "N3da", "target level: deepest occupied vs L4 (write-end pass, all levels)"),
    ("N3da", "N3d", "merge two deepest levels vs all levels (write-end pass)"),
    ("N", "Nod", "online deepest-level jobs vs no three-layer work"),
    ("N3d", "Nod", "online during the writes vs a write-end pass (deepest)"),
    ("D", "Nob", "online borrow jobs (NEW, main) vs DB4"),
    ("Nod", "Nob", "borrow L1 slices + dirty trigger vs two-level scan jobs"),
    ("N3b", "Nob", "online borrow jobs vs a write-end borrow pass"),
    ("D", "Noa", "online borrow jobs ahead of the L1 pointer (NEW) vs DB4"),
    ("N", "Noa", "ahead jobs vs no extra maintenance, same code"),
    ("N0", "Np", "overlap picks on L2->L3 vs the pointer, same binary"),
    ("N0", "Np3", "overlap picks on L2->L3 and every 3rd L1->L2 vs the pointer"),
    ("Np", "Npf", "frontier prefetch (BFS, SSSP with weights), kernel read-around unchanged"),
    ("Npfe", "Npf", "SSSP property (weight) prefetch"),
    ("Npfg", "Npf", "SSSP requests exact page runs instead of joining up to 64 KiB"),
    ("Np", "Npr", "no kernel read-around (one page per fault), no prefetch"),
    ("Np", "Nprf", "frontier prefetch without kernel read-around"),
    ("D", "N3b", "write-end borrow pass (NEW) vs DB4"),
    ("D", "Noda", "online all-level jobs (NEW) vs DB4"),
    ("D", "Nod", "online two-level jobs (NEW) vs DB4"),
    ("D", "N3da", "write-end all-level pass (NEW) vs DB4"),
    ("D", "O", "control: OLD code without three-layer vs DB4 (expect ~0)"),
]


def order(configs, repeats):
    """Interleave so no config always runs first or last: forward, reversed,
    then rotated by one, repeating."""
    rounds = []
    for r in range(repeats):
        seq = list(configs) if r % 2 == 0 else list(reversed(configs))
        k = (r // 2) % len(configs)
        rounds.append(seq[k:] + seq[:k])
    return [c for rnd in rounds for c in rnd]


def build_tree(src, bdir, targets):
    os.makedirs(bdir, exist_ok=True)
    lb.log("configuring %s" % bdir)
    subprocess.run(["cmake", "-S", src, "-B", bdir, "-DCMAKE_BUILD_TYPE=Release"], check=True)
    lb.log("building %s in %s" % (" ".join(targets), bdir))
    subprocess.run(["cmake", "--build", bdir, "-j", str(os.cpu_count() or 8), "--target"]
                   + targets, check=True)


def ctest(bdir, regex=None):
    cmd = ["ctest", "--test-dir", bdir, "--output-on-failure"]
    if regex:
        cmd += ["-R", regex]
    r = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                       universal_newlines=True)
    with open(os.path.join(bdir, "ctest.log"), "w") as f:
        f.write(r.stdout)
    tail = [l for l in r.stdout.splitlines() if "tests passed" in l]
    if r.returncode != 0:
        sys.exit("CTest failed in %s; see %s/ctest.log" % (bdir, bdir))
    return tail[-1] if tail else "no summary line"


def strip_cr(path):
    with open(path, "rb") as f:
        return f.read().replace(b"\r", b"")


def function_text(path, name):
    """Source of a top-level function (header line through its closing brace)."""
    text = strip_cr(path).decode("utf-8", "replace").split("\n")
    start = next((i for i, l in enumerate(text) if l.startswith(name)), None)
    if start is None:
        sys.exit("%s not found in %s" % (name, path))
    out, depth, seen = [], 0, False
    for l in text[start:]:
        out.append(l)
        depth += l.count("{") - l.count("}")
        seen = seen or "{" in l
        if seen and depth == 0:
            break
    return "\n".join(out)


def cmd_prepare(args):
    lb.check_root()
    work = os.path.abspath(args.work)
    os.makedirs(work, exist_ok=True)
    with lb.BenchmarkLock(args.lock):
        git = lb.git_state(lb.REPO)
        if not git.get("head"):
            sys.exit("cannot read NEW's commit: %s" % git.get("error"))
        tracked = [l for l in git.get("dirty", "").splitlines() if not l.startswith("??")]
        if tracked and not args.allow_dirty:
            sys.exit("NEW checkout has tracked changes; commit or revert them first:\n"
                     + "\n".join(tracked))
        if not args.new_only:
            lb.log("verifying the package")
            subprocess.run([sys.executable, "-I", "verify_package.py"], cwd=args.package,
                           check=True)
        dataset = lb.check_dataset(args.dataset, work, args.dataset_sha256)

        src = os.path.join(work, "src")
        trees = {"new": lb.REPO}
        for tree, sub in () if args.new_only else (("old", "strategy-optimized"),
                                                   ("db4", "db4-optimized")):
            dst = os.path.join(src, tree)
            if os.path.isdir(dst):
                shutil.rmtree(dst)
            shutil.copytree(os.path.join(args.package, "source", sub), dst, symlinks=True)
            subprocess.run(["git", "apply", "--check", OVERLAY], cwd=dst, check=True)
            subprocess.run(["git", "apply", OVERLAY], cwd=dst, check=True)
            trees[tree] = dst

        # Shared layer: the algorithms, the input loading/shuffle and the
        # result digests are the same in every tree, so only storage differs.
        # Compared with '\r' removed: the package trees are CRLF, NEW is LF.
        shared = {}
        for rel in ("app/sssp.h", "app/bfs.h", "test/paired_benchmark.h", "util/loader.h"):
            shas = {t: hashlib.sha256(strip_cr(os.path.join(p, rel))).hexdigest()
                    for t, p in trees.items()}
            if len(set(shas.values())) != 1:
                sys.exit("%s differs between trees (CR removed): %s" % (rel, shas))
            shared[rel] = shas["new"]
        driver = os.path.join("test", "test_read_write.cpp")
        for fn in ("std::string apply_alg_variant(", "void run_app(", "void load_data("):
            texts = {t: function_text(os.path.join(p, driver), fn) for t, p in trees.items()}
            if len(set(texts.values())) != 1:
                sys.exit("%s differs between the trees' drivers" % fn)
            shared[fn] = "identical"

        binaries, ctests = {}, {}
        for tree, path in trees.items():
            bdir = os.path.join(work, "build", tree)
            if tree == "new":
                build_tree(path, bdir, ["all"])
                ctests[tree] = ctest(bdir)
            else:
                build_tree(path, bdir, ["test_read_write", "test_sssp_frontier"])
                ctests[tree] = ctest(bdir, "^sssp-frontier-correctness$")
            binary = os.path.join(bdir, "test_read_write")
            binaries[tree] = {"path": binary, "sha256": lb.sha256_file(binary)}
            lb.log("%s: %s (%s)" % (tree, binaries[tree]["sha256"][:12], ctests[tree]))

        # Re-preparing on a replacement instance (spec 0.1 item 4): the
        # rebuilt binaries and NEW commit must match the frozen ones.
        frozen = lb.load_json(os.path.join(work, "env.json"))
        if frozen:
            changed = [t for t, b in binaries.items()
                       if frozen["binaries"].get(t, {}).get("sha256") != b["sha256"]]
            if frozen["new_git"].get("head") != git.get("head") or changed:
                sys.exit("rebuild does not match env.json (NEW %s vs %s, binaries changed: %s); "
                         "stop and report" % (git.get("head"), frozen["new_git"].get("head"),
                                              changed or "none"))
            lb.log("rebuild matches the frozen env.json")

        commits = lb.git(lb.REPO, "log", "--format=%H %cI %s",
                         "%s..HEAD" % OLD_BASE).splitlines()
        env = {"new_git": git, "new_commits_since_old": commits,
               "overlay_sha256": lb.sha256_file(OVERLAY), "shared_layer": shared,
               "binaries": binaries, "ctest": ctests, "dataset": dataset,
               "package": os.path.abspath(args.package) if args.package else None,
               "host": lb.host_info(work),
               "untracked_in_new": [l for l in git.get("dirty", "").splitlines()
                                    if l.startswith("??")]}
        lb.write_json(os.path.join(work, "env.json"), env)
        lb.log("prepared %s; NEW = %s" % (work, git.get("head")))


def frozen_env(args, work):
    """env.json after checking that the NEW commit, binaries, dataset and
    instance spec are still the ones prepare froze. Call under the lock."""
    env = lb.load_json(os.path.join(work, "env.json"))
    if not env:
        sys.exit("run `prepare` first (no %s/env.json)" % work)
    if (os.cpu_count() or 0) < args.cpus:
        sys.exit("need %d CPUs, have %d" % (args.cpus, os.cpu_count()))
    head = lb.git_state(lb.REPO).get("head")
    if head != env["new_git"].get("head"):
        sys.exit("NEW checkout moved from %s to %s since prepare"
                 % (env["new_git"].get("head"), head))
    for tree, b in env["binaries"].items():
        if lb.sha256_file(b["path"]) != b["sha256"]:
            sys.exit("%s binary changed since prepare: %s" % (tree, b["path"]))
    dataset = env["dataset"]
    lb.check_dataset(dataset["path"], work, dataset["sha256"])
    host = lb.host_info(work)
    prev = lb.load_json(os.path.join(work, "hosts.json"), [])
    if not prev or prev[-1].get("boot_id") != host["boot_id"]:
        prev.append(host)  # one entry per instance / boot (spec 0.1)
        lb.write_json(os.path.join(work, "hosts.json"), prev)
    for p in prev[:-1]:
        for key in ("nproc", "mem_total_gb", "cpu_model"):
            if p.get(key) != host.get(key):
                sys.exit("instance differs from the first one in %s (%s vs %s); stop "
                         "and report" % (key, p.get(key), host.get(key)))
    return env


def read_path_gate(cdir, cfg):
    """The read-path switches took effect in this run, and only where the
    configuration asks for them (test.log is the program's own output)."""
    name = os.path.basename(cdir)
    try:
        with open(os.path.join(cdir, "test.log"), errors="replace") as f:
            text = f.read()
    except OSError as e:
        return ["%s: cannot read test.log (%s)" % (name, e)]
    errs = []
    prefetched = [int(v) for v in re.findall(r"^\[FRONTIER_PREFETCH\] vertices=(\d+)", text, re.M)]
    if cfg.get("prefetch"):
        if len(prefetched) != BFS_REPS or min(prefetched) == 0:
            errs.append("%s: expected %d [FRONTIER_PREFETCH] lines with vertices > 0, got %s"
                        % (name, BFS_REPS, prefetched))
    elif prefetched:
        errs.append("%s: frontier prefetch ran in a configuration without it" % name)
    # SSSP (zjh-SVdemo-9 on): one line per repetition, with property requests
    # unless the configuration turns that step off.
    sssp = [(int(v), int(p)) for v, p in re.findall(
        r"^\[SSSP_FRONTIER_PREFETCH\] vertices=(\d+) .*property_ranges=(\d+)", text, re.M)]
    if cfg.get("prefetch"):
        with_properties = cfg.get("prefetch_properties", True)
        if (len(sssp) != BFS_REPS or min(v for v, _ in sssp) == 0 or
                any((p > 0) != with_properties for _, p in sssp)):
            errs.append("%s: expected %d [SSSP_FRONTIER_PREFETCH] lines with vertices > 0 and "
                        "property requests %s, got %s"
                        % (name, BFS_REPS, "> 0" if with_properties else "= 0", sssp))
    elif sssp:
        errs.append("%s: SSSP frontier prefetch ran in a configuration without it" % name)
    random_advice = re.search(r"@sst_read_advice: random files=[1-9]", text) is not None
    if random_advice != (cfg.get("advice") == "random"):
        errs.append("%s: SST read advice random %s, configuration says %s"
                    % (name, "applied" if random_advice else "not applied",
                       cfg.get("advice", "normal")))
    return errs


def config_run(args, env, cdir, c, position, reference, keep_store=False):
    """One write-and-read run of config c (the matrix's unit of work)."""
    cfg = CONFIGS[c]
    flags = lb.BASE_FLAGS + [
        "--three_layer_file_compaction=%s" % ("true" if cfg["three_layer"] else "false"),
        "--alg_app=" + ALG_APP,
        "--dataset_path=" + env["dataset"]["path"],
    ]
    if cfg.get("online"):  # NEW only: OLD and DB4 do not define the flag
        flags.append("--three_layer_online=true")
    if cfg.get("target"):  # NEW only, zjh-SVdemo-8 on
        flags.append("--three_layer_target=" + cfg["target"])
    if cfg.get("merge"):
        flags.append("--three_layer_merge=" + cfg["merge"])
    if cfg.get("trigger"):
        flags.append("--three_layer_trigger=" + cfg["trigger"])
    if cfg.get("windows"):
        flags.append("--three_layer_online_windows=%d" % cfg["windows"])
    if cfg.get("pick"):
        flags.append("--compaction_pick=" + cfg["pick"])
    if cfg.get("pick_l1_every"):
        flags.append("--compaction_pick_l1_every=%d" % cfg["pick_l1_every"])
    if cfg.get("dump"):
        flags.append("--bfs_layout_dump_dir=" + os.path.abspath(cdir))
    if cfg.get("advice"):
        flags.append("--sst_read_advice=" + cfg["advice"])
    if cfg.get("prefetch"):
        flags.append("--frontier_prefetch=true")
    if cfg.get("prefetch_properties") is False:
        flags.append("--frontier_prefetch_properties=false")
    if cfg.get("sssp_gap_kb") is not None:
        flags.append("--frontier_prefetch_sssp_gap_kb=%d" % cfg["sssp_gap_kb"])
    if cfg.get("cleanup"):
        flags += ["--read_phase_trim_compaction_buffers=true",
                  "--read_phase_trim_index_metadata=true"]
    if cfg["tree"] == "new" and getattr(args, "timeline_ms", 0):
        flags.append("--three_layer_timeline_ms=%d" % args.timeline_ms)
    meta = dict(cfg, config=c, position=position, shuffle=True,
                expect=lb.expected_outputs(BFS_REPS, [16]),
                binary_sha256=env["binaries"][cfg["tree"]]["sha256"])
    run_args = argparse.Namespace(**dict(vars(args), keep_db=args.keep_db or keep_store))
    return lb.run_unit(run_args, cdir, env["binaries"][cfg["tree"]]["path"], flags, meta,
                       gate_fn=lambda d: lb.case_gate(d, reference) + read_path_gate(d, cfg))


def stop_unless_completed(st, what, cdir):
    if st.get("state") == "preempted":
        sys.exit("instance rebooted during %s; rerun the same command on a same-spec "
                 "instance" % what)
    if st.get("state") != "completed":
        sys.exit("%s ended as %s (%s); stopped with its store kept in %s. Report it; do not "
                 "rerun without the user's decision." % (what, st.get("state"),
                                                         st.get("failure"), cdir))


def write_ratio_stop(work, spec, cdir, c):
    """Why to stop after run cdir, for --stop-write-ratio TARGET:BASE:LIMIT: the
    first TARGET run wrote more than LIMIT times slower than the first BASE run."""
    target, base, limit = spec.split(":")
    if c != target:
        return None
    done = [lb.case_summary(os.path.join(work, d)) for d in lb.case_dirs(work)]
    done = [s for s in done if s["state"] == "completed"]
    first = {}
    for s in done:
        first.setdefault(s["case"].get("config"), s)
    if target not in first or base not in first or first[target]["dir"] != os.path.basename(cdir):
        return None
    t, b = (first[x]["write"].get("write_total_s") for x in (target, base))
    if not t or not b or t <= float(limit) * b:
        return None
    return ("%s wrote for %.0f s, more than %s x %s (%.0f s). Stopped to report it; continue "
            "only when the user decides, with --ignore-write-ratio." % (target, t, limit, base, b))


def cmd_run(args):
    lb.check_root()
    work = os.path.abspath(args.work)
    configs = args.configs
    for c in configs:
        if c not in CONFIGS:
            sys.exit("unknown config %s (choose from %s)" % (c, ",".join(CONFIGS)))
    with lb.BenchmarkLock(args.lock):
        env = frozen_env(args, work)
        plan = order(configs, args.repeats)
        lb.write_json(os.path.join(work, "plan.json"),
                      {"order": plan, "alg_app": ALG_APP, "timeout": args.timeout})
        lb.log("plan: %s" % " ".join(plan))
        reference = env["dataset"]["sha256"] == lb.SORTED_IT2004_SHA256
        for i, c in enumerate(plan):
            cdir = os.path.join(work, "%02d-%s" % (i + 1, c))
            st = config_run(args, env, cdir, c, i + 1, reference)
            summarize(work, quiet=True)
            stop_unless_completed(st, "run %d (%s)" % (i + 1, c), cdir)
            if args.stop_write_ratio and not args.ignore_write_ratio:
                why = write_ratio_stop(work, args.stop_write_ratio, cdir, c)
                if why:
                    sys.exit(why)
    if summarize(work):
        sys.exit("gates failed; see summary.md")


# ---------------------------------------------------------------- same DB
#
# The matrix rebuilds the store for every run, and background compaction
# timing makes each build's layout differ (11-04: >=3-layer small vertices
# 6.10 M vs 4.62 M for the same NEW code). `samedb` writes one store and lets
# each reader binary reopen an untouched copy of it (--LOAD_OLD_DATA), so
# readers differ only in their read path. A reader must see the writer's
# exact small-vertex layout, or the run fails.

READER_TREES = ("db4", "old", "new")


def layout_signature(cdir):
    """The writer/reader small-vertex layout before the algorithms, without
    its timing field, or None."""
    for e in lb.load_case(cdir)[0]:
        line = e["line"]
        if line.startswith("[SMALL_VERTEX_LAYER_STATS]") and '"tag":"before_algorithms"' in line:
            stats = json.loads(line[len("[SMALL_VERTEX_LAYER_STATS]"):])
            stats.pop("collection_seconds", None)
            stats.pop("tag", None)
            return stats
    return None


def recovered_large_vertices(cdir):
    for e in lb.load_case(cdir)[0]:
        if "recovered large_vertex_set_.size()=" in e["line"]:
            return int(e["line"].rsplit("=", 1)[1])
    return None


def cmd_samedb(args):
    lb.check_root()
    work = os.path.abspath(args.work)
    if args.writer not in CONFIGS:
        sys.exit("unknown writer config %s" % args.writer)
    for t in args.readers:
        if t not in READER_TREES:
            sys.exit("unknown reader %s (choose from %s)" % (t, ",".join(READER_TREES)))
    sd = os.path.join(work, "samedb-" + args.writer)
    os.makedirs(sd, exist_ok=True)
    with lb.BenchmarkLock(args.lock):
        env = frozen_env(args, work)
        reference = env["dataset"]["sha256"] == lb.SORTED_IT2004_SHA256
        wdir = os.path.join(sd, "00-write-%s" % args.writer)
        st = config_run(args, env, wdir, args.writer, 0, reference, keep_store=True)
        stop_unless_completed(st, "the writer run (%s)" % args.writer, wdir)
        pristine = os.path.join(wdir, "store")
        if not os.path.isdir(os.path.join(pristine, "Db")):
            sys.exit("the writer's store is gone (%s); remove %s to rewrite it" % (pristine, wdir))
        want_layout = layout_signature(wdir)
        want_large = (want_layout or {}).get("large_vertices")

        plan = []
        for r in range(args.repeats):
            plan += list(args.readers) if r % 2 == 0 else list(reversed(args.readers))
        lb.write_json(os.path.join(sd, "plan.json"),
                      {"writer": args.writer, "readers": plan, "alg_app": ALG_APP})
        lb.log("same-store readers: %s" % " ".join(plan))
        for i, tree in enumerate(plan):
            cdir = os.path.join(sd, "%02d-read-%s" % (i + 1, tree))

            def seed(cdir=cdir):
                # Each reader starts from the writer's untouched files: reopening
                # still runs consolidation and an L0 compaction, and closes the
                # store, so a shared copy would drift between readers.
                db_root = os.path.join(cdir, "store")
                subprocess.run(["cp", "-a", "--reflink=auto", os.path.join(pristine, "Db"),
                                os.path.join(db_root, "Db")], check=True)
                if os.path.exists(os.path.join(pristine, "index.mmap")):
                    subprocess.run(["cp", "-a", "--reflink=auto",
                                    os.path.join(pristine, "index.mmap"), db_root], check=True)

            def gate(d):
                errs = lb.case_gate(d, reference)
                name = os.path.basename(d)
                if layout_signature(d) != want_layout:
                    errs.append("%s: small-vertex layout before the algorithms differs from "
                                "the writer's" % name)
                got_large = recovered_large_vertices(d)
                if want_large is not None and got_large != want_large:
                    errs.append("%s: recovered %s large vertices, the writer had %s"
                                % (name, got_large, want_large))
                return errs

            flags = lb.BASE_FLAGS + [
                "--LOAD_OLD_DATA=true",
                "--three_layer_file_compaction=false",
                "--alg_app=" + ALG_APP,
                "--dataset_path=" + env["dataset"]["path"],
            ]
            meta = {"role": "reader", "tree": tree, "writer": args.writer, "position": i + 1,
                    "three_layer": False, "shuffle": True, "config": "read-" + tree,
                    "expect": lb.expected_outputs(2, [16]),
                    "binary_sha256": env["binaries"][tree]["sha256"]}
            st = lb.run_unit(args, cdir, env["binaries"][tree]["path"], flags, meta,
                             pre=seed, gate_fn=gate)
            summarize_samedb(sd, quiet=True)
            stop_unless_completed(st, "reader %d (%s)" % (i + 1, tree), cdir)
    if summarize_samedb(sd):
        sys.exit("gates failed; see %s/summary.md" % sd)


def summarize_samedb(sd, quiet=False):
    cases = [lb.case_summary(os.path.join(sd, d)) for d in lb.case_dirs(sd)]
    env = lb.load_json(os.path.join(os.path.dirname(sd), "env.json"), {})
    reference = (env.get("dataset") or {}).get("sha256") == lb.SORTED_IT2004_SHA256
    errs = lb.gates(cases, reference)
    readers = [c for c in cases if c["case"].get("role") == "reader"]
    keys = [("bfs_s", "BFS s", True), ("sssp_s", "SSSP s", True), ("point_qps", "point qps", False),
            ("bfs_read_gb", "BFS read GB/rep", True), ("sssp_read_gb", "SSSP read GB/rep", True)]
    getters = {k: g for k, _, g, _ in METRICS}

    def sssp_mem(c, key):
        vals = [p[key] for p in c["phases"] if p["phase"].startswith("sssp")]
        return sum(vals) / len(vals) if vals else None

    stats = {}
    for c in readers:
        stats.setdefault(c["case"]["tree"], []).append(c)
    med = {t: {k: median(getters[k](c) for c in cs if c["state"] == "completed") for k, _, _ in keys}
           for t, cs in stats.items()}
    lb.write_json(os.path.join(sd, "summary.json"),
                  {"cases": cases, "per_reader": med, "gate_errors": errs})
    md = ["# Same-store read comparison", "",
          "Writer: %s (one store); each reader reopened an untouched copy." % (
              cases[0]["case"].get("config") if cases else "-"), "",
          "## Gates", ""] + (["- " + e for e in errs] if errs else ["- all passed"])
    md += ["", "## Runs", "",
           "| run | role | binary | state | BFS s | SSSP s | point qps | BFS read GB/rep | "
           "SSSP read GB/rep | SSSP anon GB | SSSP cache GB |", "|---" * 11 + "|"]
    for c in cases:
        md.append("| %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s |" % (
            c["dir"], c["case"].get("role", "writer"), c["case"].get("tree"), c["state"],
            lb.fmt(getters["bfs_s"](c)), lb.fmt(getters["sssp_s"](c)),
            lb.fmt(getters["point_qps"](c), 0), lb.fmt(getters["bfs_read_gb"](c)),
            lb.fmt(getters["sssp_read_gb"](c)), lb.fmt(sssp_mem(c, "anon_gb"), 2),
            lb.fmt(sssp_mem(c, "page_cache_gb"), 2)))
    trees = [t for t in READER_TREES if t in med]
    md += ["", "## Readers (median)", "", "| metric | " + " | ".join(trees) + " | new / db4 - 1 |",
           "|---" * (len(trees) + 2) + "|"]
    for k, label, _ in keys:
        rel = "-"
        if "new" in med and "db4" in med and med["db4"][k] and med["new"][k] is not None:
            rel = "%.1f%%" % ((med["new"][k] / med["db4"][k] - 1) * 100)
        md.append("| %s | %s | %s |" % (label, " | ".join(lb.fmt(med[t][k]) for t in trees), rel))
    md += ["", "## Per phase IO", ""] + lb.phase_table(cases)
    md += ["", "## SSSP work", ""] + lb.sssp_table(cases)
    with open(os.path.join(sd, "summary.md"), "w") as f:
        f.write("\n".join(md) + "\n")
    if not quiet:
        print("\n".join(md))
        lb.log("wrote %s/summary.md and summary.json" % sd)
    return errs


def median(xs):
    xs = [x for x in xs if x is not None]
    return statistics.median(xs) if xs else None


def phase_sum(c, prefix, key):
    vals = [p[key] for p in c["phases"] if p["phase"].startswith(prefix + "#")]
    return sum(vals) / len(vals) if vals else None


METRICS = [
    # (key, label, getter, lower is better)
    ("write_total_s", "write total s", lambda c: c["write"].get("write_total_s"), True),
    ("final_maintenance_s", "final maintenance s",
     lambda c: c["write"].get("final_maintenance_s"), True),
    ("bfs_s", "BFS s", lambda c: c["alg_avg_seconds"].get("bfs"), True),
    ("sssp_s", "SSSP s", lambda c: c["alg_avg_seconds"].get("sssp:bucket:16:1"), True),
    ("point_qps", "point qps", lambda c: c["point"][0].get("qps") if c["point"] else None, False),
    ("bfs_read_gb", "BFS read GB/rep", lambda c: phase_sum(c, "bfs", "read_gb"), True),
    ("sssp_read_gb", "SSSP read GB/rep",
     lambda c: phase_sum(c, "sssp:bucket:16:1", "read_gb"), True),
    ("write_phase_written_gb", "write-phase disk write GB",
     lambda c: next((p["write_gb"] for p in c["phases"] if p["phase"] == "load+write"), None),
     True),
    ("sst_gb", "SST GB", lambda c: c["write"].get("sst_gb"), True),
    ("online_jobs", "online three-layer jobs",
     lambda c: (c.get("online_three_layer") or {}).get("jobs"), True),
    ("online_input_gb", "online three-layer input GB",
     lambda c: ((c.get("online_three_layer") or {}).get("input_bytes", 0) / 1e9
                if c.get("online_three_layer") else None), True),
    ("online_borrowed_gb", "online borrowed slice GB",
     lambda c: ((c.get("online_three_layer") or {}).get("borrowed_bytes", 0) / 1e9
                if c.get("online_three_layer") else None), True),
    ("timeline_ge3_frac_mean", "write-phase mean share on >=3 layers (timeline)",
     lambda c: (c.get("layer_timeline") or {}).get("ge3_fraction_mean"), True),
    ("ge3_vertex_frac", "small vertices on >=3 layers (before algs)",
     lambda c: (c["layers_before_algorithms"] or {}).get("vertex_frac_ge3"), True),
    ("mean_layers", "mean layers per small vertex",
     lambda c: (c["layers_before_algorithms"] or {}).get("mean_layers_nonempty"), True),
    ("peak_rss_gb", "peak RSS GB", lambda c: c["peak_rss_gb"], True),
    ("wall_s", "run wall s", lambda c: c["wall_seconds"], True),
]


def summarize(work, quiet=False):
    work = os.path.abspath(work)
    cases = [lb.case_summary(os.path.join(work, d)) for d in lb.case_dirs(work)]
    env = lb.load_json(os.path.join(work, "env.json"), {})
    # Reference digests, SSSP work and a non-zero three-layer trigger hold
    # only for it-2004.
    reference = (env.get("dataset") or {}).get("sha256") == lb.SORTED_IT2004_SHA256
    errs = lb.gates(cases, reference)
    if not reference:
        errs = ["input is not it-2004: reference gates skipped"] + errs
    by_cfg = {}
    for c in cases:
        by_cfg.setdefault(c["case"].get("config"), []).append(c)
    stats = {}
    for cfg, cs in by_cfg.items():
        good = [c for c in cs if c["state"] == "completed"]
        stats[cfg] = {key: {"values": [get(c) for c in good], "median": median(get(c) for c in good)}
                      for key, _, get, _ in METRICS}
        stats[cfg]["runs"] = len(good)
    lb.write_json(os.path.join(work, "summary.json"),
                  {"env": env, "cases": cases, "per_config": stats, "gate_errors": errs})

    cfgs = [c for c in ["D", "O", "O3", "N", "N3", "N3o", "N3d", "N3da", "Nod", "Noda", "N3od", "Nob", "Noa", "N3b", "N0", "Np", "Np3", "Npf", "Npfe", "Npfg", "Npr", "Nprf"] if c in stats]
    md = ["# Ablation summary (it-2004, 34G cap)", ""]
    if env:
        md += ["- NEW: %s; overlay %s" % (env["new_git"].get("head"),
                                          env.get("overlay_sha256", "")[:12]),
               "- binaries: " + ", ".join("%s %s" % (t, b["sha256"][:12])
                                          for t, b in env.get("binaries", {}).items()),
               "- dataset: %s" % json.dumps(env.get("dataset")), ""]
    md += ["## Run status", "", "| # | config | state | exit | wall s |", "|---|---|---|---|---|"]
    for c in cases:
        md.append("| %s | %s | %s | %s | %s |" % (c["dir"], c["case"].get("config"), c["state"],
                                                   c["exit_code"], lb.fmt(c["wall_seconds"], 0)))
    md += ["", "## Gates", ""] + (["- " + e for e in errs] if errs else ["- all passed"])
    md += ["", "## Per config (median of completed runs; raw values in brackets)", "",
           "| metric | " + " | ".join("%s: %s" % (c, CONFIGS[c]["label"]) for c in cfgs) + " |",
           "|---" * (len(cfgs) + 1) + "|"]
    for key, label, _, _ in METRICS:
        cells = []
        for c in cfgs:
            v = stats[c][key]
            nd = 4 if "frac" in key else (2 if "layers" in key else 1)
            raw = ", ".join(lb.fmt(x, nd) for x in v["values"])
            cells.append("%s [%s]" % (lb.fmt(v["median"], nd), raw))
        md.append("| %s | %s |" % (label, " | ".join(cells)))
    md += ["", "## Effects (median b / median a - 1; negative = less time / fewer bytes)", "",
           "| a -> b | isolates | " + " | ".join(l for k, l, _, _ in METRICS[:9]) + " |",
           "|---" * 11 + "|"]
    for a, b, what in EFFECTS:
        if a not in stats or b not in stats:
            continue
        cells = []
        for key, _, _, _ in METRICS[:9]:
            va, vb = stats[a][key]["median"], stats[b][key]["median"]
            cells.append(lb.fmt((vb / va - 1) * 100, 1) + "%" if va and vb is not None else "-")
        md.append("| %s -> %s | %s | %s |" % (a, b, what, " | ".join(cells)))
    md += ["", "## Three-layer compaction", "",
           "| case | trigger vertices | input files L1-L4 | seconds | >=3-layer small vertices "
           "before / after |", "|---|---|---|---|---|"]
    for c in cases:
        t = c["three_layer"] or {}
        before = (c["layers_after_writes"] or {}).get("vertices_ge3")
        after = (c["layers_before_algorithms"] or {}).get("vertices_ge3")
        md.append("| %s | %s | %s | %s | %s / %s |" % (
            c["dir"], t.get("trigger_vertices", "-"), t.get("input_files", "-"),
            lb.fmt(t.get("seconds")), before, after))
    md += ["", "## Per phase IO", ""] + lb.phase_table(cases)
    md += ["", "## SSSP work", ""] + lb.sssp_table(cases)
    path = os.path.join(work, "summary.md")
    with open(path, "w") as f:
        f.write("\n".join(md) + "\n")
    if not quiet:
        print("\n".join(md))
        lb.log("wrote %s and summary.json" % path)
    return errs


def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd")
    p = sub.add_parser("prepare")
    p.add_argument("--package", help="sssp-comparison-20261103 root")
    p.add_argument("--new-only", action="store_true",
                   help="build only this checkout (no D/O configs); no package needed")
    p.add_argument("--dataset", required=True)
    p.add_argument("--dataset-sha256", default=lb.SORTED_IT2004_SHA256,
                   help="expected input hash (default: the sorted original it-2004)")
    p.add_argument("--work", required=True)
    p.add_argument("--allow-dirty", action="store_true")
    p.add_argument("--lock", default="/mnt/lsmg/.benchmark.lock")
    def run_options(r):
        r.add_argument("--work", required=True)
        r.add_argument("--repeats", type=int, default=3)
        r.add_argument("--memory-max", default="34G")
        r.add_argument("--cpus", type=int, default=16)
        r.add_argument("--timeout", type=int, default=4500,
                       help="per run, seconds (spec: 3x the expected wall time)")
        r.add_argument("--sample-interval", type=float, default=1.0)
        r.add_argument("--timeline-ms", type=int, default=0,
                       help="NEW only: print the small-vertex layer timeline every N ms")
        r.add_argument("--keep-db", action="store_true",
                       help="keep the store of passing runs too (failing runs always keep it)")
        r.add_argument("--lock", default="/mnt/lsmg/.benchmark.lock")
        r.add_argument("--after-case", help="shell command run with the case dir appended, "
                       "e.g. a copy off the instance; a non-zero exit stops the matrix")
        r.add_argument("--retry-failed", action="store_true",
                       help="redo a failed or timed-out run (moved to failed/); only on the "
                       "user's decision")

    r = sub.add_parser("run")
    run_options(r)
    r.add_argument("--configs", default=",".join(DEFAULT_CONFIGS),
                   type=lambda s: [x for x in s.split(",") if x])
    r.add_argument("--stop-write-ratio", metavar="TARGET:BASE:LIMIT",
                   help="stop after the first TARGET run if its write total exceeds LIMIT "
                        "times the first BASE run's")
    r.add_argument("--ignore-write-ratio", action="store_true",
                   help="continue past --stop-write-ratio; only on the user's decision")
    d = sub.add_parser("samedb", help="one store, read by several binaries")
    run_options(d)
    d.add_argument("--writer", default="N3", help="config that writes the store (default N3)")
    d.add_argument("--readers", default="db4,new",
                   type=lambda s: [x for x in s.split(",") if x],
                   help="reader binaries, from %s (default db4,new)" % ",".join(READER_TREES))
    s = sub.add_parser("summarize")
    s.add_argument("work")
    args = ap.parse_args()
    if args.cmd == "prepare" and not args.new_only and not args.package:
        ap.error("prepare needs --package unless --new-only")
    if args.cmd == "prepare":
        cmd_prepare(args)
    elif args.cmd == "run":
        cmd_run(args)
    elif args.cmd == "samedb":
        cmd_samedb(args)
    elif args.cmd == "summarize":
        work = os.path.abspath(args.work)
        fn = summarize_samedb if os.path.basename(work).startswith("samedb-") else summarize
        sys.exit(1 if fn(work) else 0)
    else:
        ap.print_help()


if __name__ == "__main__":
    main()
