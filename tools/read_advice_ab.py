#!/usr/bin/env python3
"""Read-phase IO A/B for it-2004 under the 34G cap: --sst_read_advice normal vs random.

Each case is one full test_read_write run (load, write phase, BFS x2, SSSP x2,
point reads) in its own systemd unit with MemoryMax=34G and no swap, the same
configuration as the 2026-11-03 01-A1 run plus three-layer compaction. While
the unit runs, the cgroup is sampled every --sample-interval seconds and every
output line is timestamped, so the summary can split disk reads, refaults and
CPU by phase (see lsmg_bench.py).

Run as root on the server. The input is the sorted original it-2004 (its
SHA256 is checked), shuffled in the program with --shuffle_edge=true:

  python3 tools/read_advice_ab.py run \
      --dataset /mnt/lsmg/datasets/It-2004/it-2004.txt.b \
      --work /mnt/lsmg/runs/20261104-read-advice-ab --build

  python3 tools/read_advice_ab.py summarize /mnt/lsmg/runs/20261104-read-advice-ab

`run` builds test_read_write from this checkout into <work>/build (--build) or
uses --binary and runs the cases in order. Each case is gated as soon as it
ends; a failure stops with that case's store kept. It is resumable: completed
cases are skipped and a preempted one is redone, so after a spot preemption
rerun the same command; a failed case is redone only with --retry-failed.
Optional extras:

  --sssp-widths 16,64,256   also run SSSP with wider distance buckets (same DB)
  --ra-kb 16                add a case with read advice normal but the disk's
                            read_ahead_kb set to 16 (restored afterwards)
  --repeats 2               run the case list twice (A B A B) to see drift

Only width 16 is checked against the deterministic SSSP work counters.
"""

import argparse
import json
import os
import subprocess
import sys

import lsmg_bench as lb


def build(work):
    bdir = os.path.join(work, "build")
    os.makedirs(bdir, exist_ok=True)
    lb.log("configuring %s" % bdir)
    subprocess.run(["cmake", "-S", lb.REPO, "-B", bdir, "-DCMAKE_BUILD_TYPE=Release"],
                   check=True)
    lb.log("building test_read_write")
    subprocess.run(["cmake", "--build", bdir, "--target", "test_read_write",
                    "-j", str(os.cpu_count() or 8)], check=True)
    return os.path.join(bdir, "test_read_write")


def check_binary(binary):
    # The flag is validated right after flag parsing, before any dataset IO.
    r = subprocess.run([binary, "--sst_read_advice=bogus"], stdout=subprocess.PIPE,
                       stderr=subprocess.STDOUT, universal_newlines=True, timeout=60)
    if r.returncode != 2 or "sst_read_advice" not in r.stdout:
        sys.exit("%s does not support --sst_read_advice (exit %d); build 5dbdc31 or later"
                 % (binary, r.returncode))


def set_read_ahead(dev, kb):
    with open("/sys/block/%s/queue/read_ahead_kb" % dev, "w") as f:
        f.write(str(kb))


def case_list(args):
    cases = [{"id": "normal", "advice": "normal", "ra_kb": None},
             {"id": "random", "advice": "random", "ra_kb": None}]
    if args.ra_kb is not None:
        cases.append({"id": "normal-ra%d" % args.ra_kb, "advice": "normal",
                      "ra_kb": args.ra_kb})
    out = []
    for rep in range(args.repeats):
        for c in cases:
            c = dict(c)
            c["dir"] = "%02d-%s" % (len(out) + 1, c["id"])
            c["repeat"] = rep
            out.append(c)
    return out


def run_case(args, binary, case, host, reference):
    case = dict(case, three_layer=True, shuffle=True,
                expect=lb.expected_outputs(2, args.sssp_widths))
    flags = lb.BASE_FLAGS + [
        "--three_layer_file_compaction=true",
        "--alg_app=" + ",".join(["bfs"] + ["sssp:bucket:%d:1" % w
                                            for w in args.sssp_widths]),
        "--sst_read_advice=" + case["advice"],
        "--dataset_path=" + args.dataset,
    ]
    dev = host["disk"].get("device")
    saved = {}

    def pre():
        if case["ra_kb"] is None:
            return
        if not dev:
            sys.exit("cannot find the block device for %s" % args.work)
        saved["kb"] = int(lb.read_text("/sys/block/%s/queue/read_ahead_kb" % dev))
        set_read_ahead(dev, case["ra_kb"])
        lb.log("read_ahead_kb %s: %d -> %d" % (dev, saved["kb"], case["ra_kb"]))

    def post():
        if "kb" in saved:
            set_read_ahead(dev, saved["kb"])
            lb.log("read_ahead_kb %s restored to %d" % (dev, saved["kb"]))

    return lb.run_unit(args, os.path.join(args.work, case["dir"]), binary, flags,
                       case, pre, post, gate_fn=lambda d: lb.case_gate(d, reference))


def cmd_run(args):
    lb.check_root()
    if (os.cpu_count() or 0) < args.cpus:
        sys.exit("need %d CPUs, have %d" % (args.cpus, os.cpu_count()))
    if not os.path.exists(args.dataset):
        sys.exit("dataset not found: " + args.dataset)
    os.makedirs(args.work, exist_ok=True)
    with lb.BenchmarkLock(args.lock):
        dataset = lb.check_dataset(args.dataset, args.work, args.dataset_sha256)
        binary = build(args.work) if args.build else os.path.abspath(args.binary)
        check_binary(binary)
        host = lb.host_info(args.work)
        host.update({"binary": binary, "binary_sha256": lb.sha256_file(binary),
                     "git": lb.git_state(lb.REPO), "dataset": dataset})
        lb.write_json(os.path.join(args.work, "host.json"), host)
        lb.log("disk %s" % json.dumps(host["disk"]))
        cases = case_list(args)
        lb.write_json(os.path.join(args.work, "plan.json"),
                      {"cases": cases, "sssp_widths": args.sssp_widths})
        reference = dataset["sha256"] == lb.SORTED_IT2004_SHA256
        for case in cases:
            st = run_case(args, binary, case, host, reference)
            summarize(args.work, reference, quiet=True)
            if st.get("state") == "preempted":
                sys.exit("instance rebooted during %s; rerun the same command" % case["dir"])
            if st.get("state") != "completed":
                sys.exit("%s ended as %s (%s); stopped with its store kept. Report it; do "
                         "not rerun without the user's decision."
                         % (case["dir"], st.get("state"), st.get("failure")))
    if summarize(args.work, reference):
        sys.exit("gates failed; see summary.md")


def summarize(work, reference=True, quiet=False):
    cases = [lb.case_summary(os.path.join(work, d)) for d in lb.case_dirs(work)]
    errs = lb.gates(cases, reference)
    host = lb.load_json(os.path.join(work, "host.json"), {})
    lb.write_json(os.path.join(work, "summary.json"),
                  {"host": host, "cases": cases, "gate_errors": errs})

    md = ["# Read-advice A/B summary", ""]
    if host:
        git = host.get("git") or {"head": host.get("git_head"), "dirty": host.get("git_dirty")}
        md += ["- git: %s%s" % (git.get("head"), " (dirty)" if git.get("dirty") else ""),
               "- dataset: %s" % json.dumps(host.get("dataset")),
               "- disk: %s" % json.dumps(host.get("disk")), ""]
    md += ["## Gates", ""]
    md += ["- " + e for e in errs] if errs else ["- all passed"]
    md += ["", "## Algorithm time (driver average over reps, seconds)", ""]
    algs = sorted({k for c in cases for k in c["alg_avg_seconds"]})
    md += ["| case | advice | ra_kb | " + " | ".join(algs) + " | point qps |",
           "|---" * (len(algs) + 4) + "|"]
    for c in cases:
        qps = c["point"][0].get("qps") if c["point"] else None
        ra = c["case"].get("ra_kb")
        md.append("| %s | %s | %s | %s | %s |" % (
            c["dir"], c["case"].get("advice"), ra if ra is not None else "-",
            " | ".join(lb.fmt(c["alg_avg_seconds"].get(a)) for a in algs), lb.fmt(qps, 0)))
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
    r = sub.add_parser("run")
    r.add_argument("--dataset", required=True)
    r.add_argument("--dataset-sha256", default=lb.SORTED_IT2004_SHA256,
                   help="expected input hash (default: the sorted original it-2004); "
                   "'' skips the check and the reference gates")
    r.add_argument("--work", required=True, help="output + DB directory (needs ~25 GB free)")
    g = r.add_mutually_exclusive_group(required=True)
    g.add_argument("--build", action="store_true", help="build this checkout into <work>/build")
    g.add_argument("--binary", help="an existing test_read_write (5dbdc31 or later)")
    r.add_argument("--sssp-widths", default="16",
                   type=lambda s: [int(x) for x in s.split(",") if x])
    r.add_argument("--ra-kb", type=int, help="extra case: read_ahead_kb on the DB disk")
    r.add_argument("--repeats", type=int, default=1)
    r.add_argument("--memory-max", default="34G")
    r.add_argument("--cpus", type=int, default=16)
    r.add_argument("--timeout", type=int, default=10800, help="per case, seconds")
    r.add_argument("--sample-interval", type=float, default=1.0)
    r.add_argument("--keep-db", action="store_true")
    r.add_argument("--lock", default="/mnt/lsmg/.benchmark.lock",
                   help="exclusive lock file shared by all timed runs; '' disables")
    r.add_argument("--after-case", help="shell command run with the case dir appended")
    r.add_argument("--retry-failed", action="store_true",
                   help="redo a failed or timed-out case (moved to failed/); only on the "
                   "user's decision")
    s = sub.add_parser("summarize")
    s.add_argument("work")
    s.add_argument("--no-reference", action="store_true",
                   help="do not compare digests with the it-2004 reference")
    args = ap.parse_args()
    if args.cmd == "run":
        if 16 not in args.sssp_widths:
            ap.error("--sssp-widths must include 16 (the gated width)")
        cmd_run(args)
    elif args.cmd == "summarize":
        sys.exit(1 if summarize(args.work, not args.no_reference) else 0)
    else:
        ap.print_help()


if __name__ == "__main__":
    main()
