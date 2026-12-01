#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Inject synthetic large-degree vertices into a binary graph dataset.

Input format (Lsmg binary, same as it-2004.txt.b):
    flat little-endian uint64 pairs (src, dst), no header.
    edge_num = file_size / 16; node_num = max_vid + 1 (computed by loader).

Outputs (under --out-dir):
    <stem>-inj.b           original edges + synthetic edges (main A/B runs)
    <stem>-large-only.b    synthetic edges only (read-phase / point-query tests)
    <stem>-inj.meta         key=value metadata, including synthetic src IDs
    <stem>-large-only.meta  same metadata for the read-only file

The synthetic vertex ids start at max_vid + 1, so node_num grows by M and the
original graph is untouched. Properties are not stored in the dataset: the
test derives property = (src+dst)%64 itself, so injected edges verify cleanly.

Default S1: M=10 synthetic vertices, each with K=1,000,000 random dsts
(10M extra edges, ~1% of it-2004, +160MB file).

Usage (on the server, as root):
    python3 dataset/inject_large_vertices.py \
        --src /Neu/Datasets/It-2004/it-2004.txt.b \
        --out-dir /Neu/Datasets/It-2004
"""

import argparse
import os
import random
import struct


def scan_max_vid(path):
    """One streaming pass: return (max_vid, edge_count)."""
    max_vid = 0
    n = 0
    with open(path, "rb") as f:
        while True:
            chunk = f.read(16 * 1024 * 1024)
            if not chunk:
                break
            if len(chunk) % 16:
                raise SystemExit(f"bad binary tail: {len(chunk)} bytes")
            for i in range(0, len(chunk), 16):
                u, v = struct.unpack_from("<QQ", chunk, i)
                if u > max_vid:
                    max_vid = u
                if v > max_vid:
                    max_vid = v
                n += 1
    return max_vid, n


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--src", required=True, help="input binary dataset (e.g. it-2004.txt.b)")
    ap.add_argument("--out-dir", required=True, help="output directory")
    ap.add_argument("--m", type=int, default=10, help="number of synthetic large vertices")
    ap.add_argument("--k", type=int, default=1000000, help="out-degree of each synthetic vertex")
    ap.add_argument("--seed", type=int, default=20260814, help="RNG seed (deterministic)")
    ap.add_argument("--force", action="store_true",
                    help="overwrite existing output files")
    args = ap.parse_args()

    if args.m <= 0:
        ap.error("--m must be positive")
    if args.k <= 0:
        ap.error("--k must be positive")

    os.makedirs(args.out_dir, exist_ok=True)

    if args.k > 32767:
        print("NOTE: degree > 32767 overflows the 15-bit promotion counter;")
        print("      use --large_vertex=0 as the pure-LSM control (not a huge threshold).")

    # Strip a trailing ".b" and then a trailing ".txt" so
    # "it-2004.txt.b" yields the clean stem "it-2004".
    stem = os.path.basename(args.src)
    for ext in (".b", ".txt"):
        if stem.endswith(ext):
            stem = stem[: -len(ext)]
    out_full = os.path.join(args.out_dir, stem + "-inj.b")
    out_large = os.path.join(args.out_dir, stem + "-large-only.b")
    out_full_meta = os.path.join(args.out_dir, stem + "-inj.meta")
    out_large_meta = os.path.join(args.out_dir, stem + "-large-only.meta")

    outputs = (out_full, out_large, out_full_meta, out_large_meta)
    if not args.force:
        existing = [path for path in outputs if os.path.exists(path)]
        if existing:
            names = ", ".join(existing)
            raise SystemExit(
                "refusing to overwrite existing output(s): " + names +
                "; pass --force after checking the paths"
            )

    print(f"scanning {args.src} ...")
    max_vid, n_orig = scan_max_vid(args.src)
    print(f"original edges={n_orig}  max_vid={max_vid}")

    if args.k > max_vid + 1:
        ap.error(f"--k={args.k} exceeds the destination population {max_vid + 1}")

    rng = random.Random(args.seed)
    syn_start = max_vid + 1

    def synthetic_edges():
        for i in range(args.m):
            src = syn_start + i
            for dst in rng.sample(range(max_vid + 1), args.k):
                yield src, dst

    total = n_orig + args.m * args.k
    print(f"writing {out_full} ({total} edges) and {out_large} ({args.m * args.k} edges) ...")
    with open(out_full, "wb") as ff, open(out_large, "wb") as fl:
        # Stream-copy the original file (avoids holding 18GB in RAM).
        with open(args.src, "rb") as f:
            while True:
                chunk = f.read(16 * 1024 * 1024)
                if not chunk:
                    break
                ff.write(chunk)
        # Append synthetic edges.
        # Buffer records into reasonably large chunks.  The old one-record
        # write loop is correct but needlessly expensive for the 1000x1M case.
        chunk_size = 65536
        for i in range(args.m):
            src = syn_start + i
            dsts = rng.sample(range(max_vid + 1), args.k)
            for begin in range(0, len(dsts), chunk_size):
                chunk = dsts[begin:begin + chunk_size]
                # Interleave [src, dst] in a slice assignment, then let
                # struct.pack encode the whole chunk in C.  This avoids a
                # Python pack_into call for every edge in the 1B-edge run.
                flat = [src] * (2 * len(chunk))
                flat[1::2] = chunk
                buf = struct.pack("<" + "QQ" * len(chunk), *flat)
                ff.write(buf)
                fl.write(buf)

    meta = (
        f"source={args.src}\n"
        f"original_edge_count={n_orig}\n"
        f"original_max_vid={max_vid}\n"
        f"synthetic_src_begin={syn_start}\n"
        f"synthetic_src_end={syn_start + args.m - 1}\n"
        f"synthetic_vertex_count={args.m}\n"
        f"synthetic_degree={args.k}\n"
        f"synthetic_edge_count={args.m * args.k}\n"
        f"seed={args.seed}\n"
    )
    with open(out_full_meta, "w", encoding="utf-8") as f:
        f.write(meta)
    with open(out_large_meta, "w", encoding="utf-8") as f:
        f.write(meta)

    print("done.")
    print(f"  {out_full}:   {total} edges, {os.path.getsize(out_full) / 2**30:.2f} GiB")
    print(f"  {out_large}:  {args.m * args.k} edges, {os.path.getsize(out_large) / 2**30:.2f} GiB")
    print(f"  synthetic src range: {syn_start}..{syn_start + args.m - 1}")


if __name__ == "__main__":
    main()
