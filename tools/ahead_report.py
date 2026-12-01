#!/usr/bin/env python3
"""Report for the ahead-trigger and overlap-pick tests
(docs/measurement/ahead_it2004_20261106.md, overlap_pick_it2004_20261106.md).

  python3 tools/ahead_report.py <work>

Reads the run directories that tools/ablation_run.py left in <work> and writes
<work>/ahead_report.md and <work>/ahead_report.json: write speed per phase, the
write tail, where the online jobs ran, per-repetition read times, compaction
bytes, the layout, and the memory the read phase really had. It only reads the logs, so it
can run while the matrix is still going.
"""

import json
import os
import re
import statistics
import sys

import lsmg_bench as lb

ORDER = ["D", "N", "Noa", "N0", "Np", "Np3", "N0d", "Npd", "Npf", "Npfe", "Npfg", "Npr", "Nprf"]
SSSP = "sssp"


def first_ts(tl, pattern):
    for e in tl:
        if re.search(pattern, e["line"]):
            return e["timestamp"]
    return None


def number(tl, pattern):
    for e in tl:
        m = re.search(pattern, e["line"])
        if m:
            return float(m.group(1))
    return None


def rep_times(tl):
    """{algorithm: [seconds per repetition]}: a run_time= line is followed by
    that repetition's [PAIRED_RESULT]."""
    out, pending = {}, None
    for e in tl:
        m = re.search(r"run_time=([0-9.eE+-]+)", e["line"])
        if m:
            pending = float(m.group(1))
        elif e["line"].startswith("[PAIRED_RESULT]") and pending is not None:
            alg = json.loads(e["line"][len("[PAIRED_RESULT]"):])["algorithm"]
            out.setdefault(alg, []).append(pending)
            pending = None
    return out


def phase_memory(phases, prefix):
    rows = [p for p in phases if p["phase"].startswith(prefix)]
    if not rows:
        return {}
    return {"anon_gb": max(p["anon_gb"] for p in rows),
            "page_cache_gb": min(p["page_cache_gb"] for p in rows),
            "read_gb": sum(p["read_gb"] for p in rows)}


def run_report(cdir):
    s = lb.case_summary(cdir)
    tl, _ = lb.load_case(cdir)
    t1 = first_ts(tl, r"@Insert edge time1:")
    t2 = first_ts(tl, r"@Insert edge time2:")
    settled = first_ts(tl, r"^\[SMALL_VERTEX_LAYER_STATS\].*after_writes_before_large_migration")
    jobs = {"phase1": [0, 0.0], "phase2": [0, 0.0], "tail": [0, 0.0]}
    biggest = {"seconds": 0.0, "files": 0, "l0_files_max": 0}
    job_lines = 0
    for e in tl:
        if not e["line"].startswith("[THREE_LAYER_ONLINE]"):
            continue
        j = json.loads(e["line"][len("[THREE_LAYER_ONLINE]"):])
        job_lines += 1
        where = ("phase1" if t1 and e["timestamp"] < t1 else
                 "phase2" if t2 and e["timestamp"] < t2 else "tail")
        jobs[where][0] += 1
        jobs[where][1] += j["seconds"]
        biggest["seconds"] = max(biggest["seconds"], j["seconds"])
        biggest["files"] = max(biggest["files"], sum(j["input_files"]))
        biggest["l0_files_max"] = max(biggest["l0_files_max"], j["l0_files_after"])
    io = (lb.tagged(tl, "[WRITE_PHASE_IO]") or [None])[0]
    steps = (lb.tagged(tl, "[L1_STEP_STATS]") or [None])[0]
    online = s.get("online_three_layer") or {}
    layers = {x.get("tag"): x for x in lb.tagged(tl, "[SMALL_VERTEX_LAYER_STATS]")}
    before = layers.get("before_algorithms") or {}
    rows, records = before.get("by_layer_count") or [], before.get("indexed_records") or 0
    write = s["write"]
    tail = settled - t2 if settled and t2 else None
    p1, p2 = write.get("write_phase1_s"), write.get("write_phase2_s")
    r = {
        "dir": s["dir"], "config": s["case"].get("config"), "state": s["state"],
        "write_phase1_s": p1, "write_phase2_s": p2,
        "write_phase1_qps": number(tl, r"@Insert edge time1 QPS: ([0-9.eE+-]+)"),
        "write_phase2_qps": number(tl, r"@Insert edge time2 QPS: ([0-9.eE+-]+)"),
        "write_tail_s": tail,
        "write_until_settled_s": p1 + p2 + tail if None not in (p1, p2, tail) else None,
        "write_total_s": write.get("write_total_s"),
        "rep_seconds": rep_times(tl),
        "point_qps": s["point"][0].get("qps") if s["point"] else None,
        "disk_write_gb": next((p["write_gb"] for p in s["phases"] if p["phase"] == "load+write"), None),
        "sst_gb": write.get("sst_gb"),
        "compaction_write_gb": io["total_write_bytes"] / 1e9 if io else None,
        "l1_to_l2_write_gb": io["leveled"]["L2"]["write_bytes"] / 1e9 if io else None,
        "l2_to_l3_write_gb": io["leveled"]["L3"]["write_bytes"] / 1e9 if io else None,
        "whole_file_write_gb": io["whole_file_compaction"]["write_bytes"] / 1e9 if io else None,
        "l1_steps": (steps or {}).get("steps"),
        "l1_direct_moves": (steps or {}).get("direct_moves"),
        "l1_l2_input_files": (steps or {}).get("l2_input_files"),
        "l2_steps": (steps or {}).get("l2_steps"),
        "l2_direct_moves": (steps or {}).get("l2_direct_moves"),
        "overlap_picks": (steps or {}).get("overlap_picks"),
        "parallel_range_skips": (steps or {}).get("parallel_range_skips"),
        "record_weighted_layers": (sum(x["layers"] * x["indexed_records"] for x in rows) / records
                                   if records else None),
        "single_layer_record_share": (sum(x["indexed_records"] for x in rows if x["layers"] == 1)
                                      / records if records else None),
        "jobs": job_lines if online else None,
        "job_cycles": online.get("cycles"),
        "job_candidates": online.get("trigger_vertices"),
        "job_seconds": online.get("seconds"),
        "job_input_files": online.get("input_files"),
        "job_l3_files": online.get("target_level_files"),
        "jobs_by_phase": jobs if online else None,
        "biggest_job": biggest if online else None,
        "ge3_after_writes": (s["layers_after_writes"] or {}).get("vertices_ge3"),
        "ge3_frac_after_writes": (s["layers_after_writes"] or {}).get("vertex_frac_ge3"),
        "mean_layers_after_writes": (s["layers_after_writes"] or {}).get("mean_layers_nonempty"),
        "ge3_frac_write_mean": (s["layer_timeline"] or {}).get("ge3_fraction_mean"),
        "mean_layers_write_mean": (s["layer_timeline"] or {}).get("mean_layers_mean"),
        "files_L1_to_L4": (s["layers_before_algorithms"] or {}).get("sst_files_L1_to_L4"),
        "input_resident_gib": number(tl, r"@input graphdata kept resident\(GB\): ([0-9.]+)"),
        "input_released": s["input_released"],
        "bfs_memory": phase_memory(s["phases"], "bfs#"),
        "sssp_memory": phase_memory(s["phases"], "sssp"),
        "point_memory": phase_memory(s["phases"], "point"),
        "peak_rss_gb": s["peak_rss_gb"],
        "wall_s": s["wall_seconds"],
    }
    return r


def median(xs):
    xs = [x for x in xs if x is not None]
    return statistics.median(xs) if xs else None


METRICS = [
    ("BFS rep 1 (s)", lambda r: (r["rep_seconds"].get("bfs") or [None])[0], 2),
    ("BFS rep 2 (s)", lambda r: (r["rep_seconds"].get("bfs") or [None, None])[1], 2),
    ("SSSP rep 1 (s)", lambda r: (r["rep_seconds"].get(SSSP) or [None])[0], 2),
    ("SSSP rep 2 (s)", lambda r: (r["rep_seconds"].get(SSSP) or [None, None])[1], 2),
    ("point qps", lambda r: r["point_qps"], 0),
    ("BFS read GB", lambda r: r["bfs_memory"].get("read_gb"), 1),
    ("SSSP read GB", lambda r: r["sssp_memory"].get("read_gb"), 1),
    ("write phase 1 (s)", lambda r: r["write_phase1_s"], 1),
    ("write phase 2 (s)", lambda r: r["write_phase2_s"], 1),
    ("write phase 1 QPS", lambda r: r["write_phase1_qps"], 0),
    ("write phase 2 QPS", lambda r: r["write_phase2_qps"], 0),
    ("write tail after the writers end (s)", lambda r: r["write_tail_s"], 1),
    ("write until settled (s)", lambda r: r["write_until_settled_s"], 1),
    ("disk write in load+write (GB)", lambda r: r["disk_write_gb"], 1),
    ("compaction write, all levels (GB)", lambda r: r["compaction_write_gb"], 2),
    ("L1->L2 write (GB)", lambda r: r["l1_to_l2_write_gb"], 2),
    ("L2->L3 write (GB)", lambda r: r["l2_to_l3_write_gb"], 2),
    ("whole-file write (GB)", lambda r: r["whole_file_write_gb"], 2),
    ("L1->L2 steps", lambda r: r["l1_steps"], 0),
    ("L1->L2 direct moves", lambda r: r["l1_direct_moves"], 0),
    ("L2 files rewritten by L1->L2", lambda r: r["l1_l2_input_files"], 0),
    ("L2->L3 steps", lambda r: r["l2_steps"], 0),
    ("L2->L3 direct moves", lambda r: r["l2_direct_moves"], 0),
    ("overlap picks", lambda r: r["overlap_picks"], 0),
    ("parallel tasks skipped (range taken)", lambda r: r["parallel_range_skips"], 0),
    ("record-weighted layers before algorithms", lambda r: r["record_weighted_layers"], 3),
    ("single-layer record share before algorithms", lambda r: r["single_layer_record_share"], 4),
    (">=3-layer share during writes", lambda r: r["ge3_frac_write_mean"], 4),
    ("mean layers during writes", lambda r: r["mean_layers_write_mean"], 3),
    (">=3-layer vertices after writes", lambda r: r["ge3_after_writes"], 0),
    (">=3-layer share after writes", lambda r: r["ge3_frac_after_writes"], 4),
    ("mean layers after writes", lambda r: r["mean_layers_after_writes"], 3),
    ("SST (GB)", lambda r: r["sst_gb"], 1),
]


def main():
    if len(sys.argv) != 2:
        sys.exit(__doc__)
    work = os.path.abspath(sys.argv[1])
    runs = [run_report(os.path.join(work, d)) for d in lb.case_dirs(work)]
    done = [r for r in runs if r["state"] == "completed"]
    cfgs = [c for c in ORDER if any(r["config"] == c for r in done)]
    by = {c: [r for r in done if r["config"] == c] for c in cfgs}

    md = ["# Ahead trigger report", "", "| run | config | state | wall s |", "|---|---|---|---|"]
    md += ["| %s | %s | %s | %s |" % (r["dir"], r["config"], r["state"], lb.fmt(r["wall_s"], 0))
           for r in runs]

    # Every other configuration against the same-binary baseline.
    base = next((c for c in ("N0", "N0d", "N", "D", "Np") if c in cfgs), None)
    pairs = [(c, base) for c in cfgs if c != base]
    # The read-path switches sit on top of Np: compare them with Np as well.
    if "Np" in cfgs and base != "Np":
        pairs += [(c, "Np") for c in ("Npf", "Npfe", "Npfg", "Npr", "Nprf") if c in cfgs]
    if "Noa" in cfgs and "D" in cfgs and base != "D":
        pairs.append(("Noa", "D"))
    md += ["", "## Medians (raw values in brackets)", "",
           "| metric | " + " | ".join(cfgs + ["%s vs %s" % p for p in pairs]) + " |",
           "|---" * (len(cfgs) + len(pairs) + 1) + "|"]
    med = {}
    for label, get, nd in METRICS:
        cells, med[label] = [], {}
        for c in cfgs:
            vals = [get(r) for r in by[c]]
            med[label][c] = median(vals)
            cells.append("%s [%s]" % (lb.fmt(med[label][c], nd),
                                      ", ".join(lb.fmt(v, nd) for v in vals)))
        rel = []
        for c, against in pairs:
            a, b = med[label].get(against), med[label].get(c)
            rel.append("%+.1f%%" % ((b / a - 1) * 100) if a and b is not None else "-")
        md.append("| %s |" % " | ".join([label] + cells + rel))

    md += ["", "## Online jobs", "",
           "| run | jobs | cycles | candidates | job s | input files | L3 files | phase 1 jobs/s | "
           "phase 2 jobs/s | tail jobs/s | longest job s | largest job files | max L0 files after |",
           "|---" * 13 + "|"]
    for r in done:
        if r["jobs"] is None:
            continue
        p, b = r["jobs_by_phase"], r["biggest_job"]
        md.append("| %s | %s | %s | %s | %s | %s | %s | %d / %.1f | %d / %.1f | %d / %.1f | %.2f | %d | %d |" % (
            r["dir"], r["jobs"], r["job_cycles"], r["job_candidates"], lb.fmt(r["job_seconds"]),
            r["job_input_files"], r["job_l3_files"], p["phase1"][0], p["phase1"][1],
            p["phase2"][0], p["phase2"][1], p["tail"][0], p["tail"][1], b["seconds"], b["files"],
            b["l0_files_max"]))

    md += ["", "## Read-path switches (from each run's test.log)", "",
           "| run | SST read advice | prefetch: vertices / requests / requested GB per BFS repetition | "
           "SSSP per repetition: vertices / edge-body requests / GB / property requests / GB |",
           "|---|---|---|---|"]
    for r in done:
        try:
            with open(os.path.join(work, r["dir"], "test.log"), errors="replace") as f:
                text = f.read()
        except OSError:
            text = ""
        advice = re.search(r"@sst_read_advice: (\w+)", text)
        reps = re.findall(r"^\[FRONTIER_PREFETCH\] vertices=(\d+) ranges=(\d+) bytes=(\d+)", text, re.M)
        sssp = re.findall(r"^\[SSSP_FRONTIER_PREFETCH\] vertices=(\d+) ranges=(\d+) bytes=(\d+) "
                          r"property_ranges=(\d+) property_bytes=(\d+)", text, re.M)
        md.append("| %s | %s | %s | %s |" % (
            r["dir"], advice.group(1) if advice else "normal",
            "; ".join("%s / %s / %.2f" % (v, n, int(b) / 1e9) for v, n, b in reps) or "off",
            "; ".join("%s / %s / %.2f / %s / %.2f" % (v, n, int(b) / 1e9, pn, int(pb) / 1e9)
                      for v, n, b, pn, pb in sssp) or "off"))

    md += ["", "## Memory in the read phase", "",
           "Anon is the largest and page cache the smallest value at the end of an algorithm "
           "repetition.", "",
           "| run | input resident GiB | input released | BFS anon GB | BFS cache GB | SSSP anon GB | "
           "SSSP cache GB | point anon GB | point cache GB | peak RSS GB |", "|---" * 10 + "|"]
    for r in done:
        b, s, p = r["bfs_memory"], r["sssp_memory"], r["point_memory"]
        md.append("| %s | %s | %s | %s | %s | %s | %s | %s | %s | %s |" % (
            r["dir"], lb.fmt(r["input_resident_gib"]), r["input_released"],
            lb.fmt(b.get("anon_gb")), lb.fmt(b.get("page_cache_gb")),
            lb.fmt(s.get("anon_gb")), lb.fmt(s.get("page_cache_gb")),
            lb.fmt(p.get("anon_gb")), lb.fmt(p.get("page_cache_gb")), lb.fmt(r["peak_rss_gb"])))

    md += ["", "## Files after the writes (L1-L4)", ""]
    md += ["- %s: %s" % (r["dir"], r["files_L1_to_L4"]) for r in done]

    with open(os.path.join(work, "ahead_report.md"), "w") as f:
        f.write("\n".join(md) + "\n")
    lb.write_json(os.path.join(work, "ahead_report.json"), {"runs": runs, "medians": med})
    print("\n".join(md))


if __name__ == "__main__":
    main()
