# Degree-Aware Storage Engine for LSMGraph

Web and social graphs often have many vertices with short adjacency lists and a few hubs with very long ones. In a single LSM-tree, updates to a hub can spread its edges across levels, making compaction rewrite parts of a large adjacency list and point lookups search across files.

This single-machine graph engine extends **LSMGraph** with two storage paths. Low-degree vertices stay in a leveled LSM-tree. Once a source vertex crosses the promotion threshold, its new edges go to buckets partitioned by destination. An edge lookup can target the bucket for its destination, and a traversal can stream disjoint bucket runs without copying the hub's neighbor list. Online checkpoints let readers query a retained snapshot while writes continue.

Across **it-2004**, **Friendster**, and **UK-2007**, commit `3bffc55` achieved lower mean runtimes than the corresponding LSMGraph baselines in **all 18 algorithm–dataset comparisons**. Each mean covers two runs on the same database. [Benchmark results](#single-machine-benchmark)

- Ingestion, including maintenance, took **33–44% less wall-clock time**.
- On the first lookup pass after graph analytics, the engine delivered **5.58–6.49× the baseline throughput** and reduced P99 latency by **74.8–90.2%**. First-pass P99 was **0.718 ms** on it-2004, **0.913 ms** on Friendster, and **1.030 ms** on UK-2007. Replaying the same 500,000 lookups per graph delivered **93–163× the baseline replay throughput**.
- Speedups ranged from **10.1–16.6×** on 1-hop expansion, **2.65–6.40×** on SSSP, **1.30–3.41×** on BFS, **1.32–1.64×** on PageRank, **1.29–1.87×** on PPR, and **1.13–1.55×** on CC.
- On UK-2007, the engine ingested **6.60 billion edges** and completed all six workloads and one million weighted lookups under a **115 GiB** memory cap with swap disabled.
- **All 36 algorithm runs passed their reference checks**, and all **3,000,000 weighted lookups** returned the expected edge weight.

---

## Architecture & Key Capabilities

- **Degree-Aware Dual-Path Storage** ([storage engine](src/lsmstore.cpp), [bucket store](src/bucket.cpp)):
  Ordinary vertices remain in the leveled LSM-tree. Three-layer whole-file compaction is optional and was disabled in the reported runs. Once a source vertex crosses the promotion threshold, new edges go to destination-partitioned buckets. On the bucket path, the destination selects one bucket and a sparse index narrows the search within a run.
- **Zero-Copy Disjoint-Run Iteration & Safe File Lifecycle** ([disjoint-run test](test/test_bucket_disjoint_runs.cpp)):
  When a hub's bucket runs cover disjoint destination ranges, iterators stream edges directly in place without allocating or copying a deduplicated neighbor buffer. Every active reader pins the bucket SSTs it references, so background compactions retire and unlink replaced files only after all concurrent readers finish.
- **Workload-Aware Graph Execution** ([BFS](app/bfs.h), [SSSP](app/sssp.h), [PageRank](app/pagerank.h), [k-hop](app/khop.h), [scan scheduler](core/scan_tile_workload.h)):
  BFS and 1-hop expansion can read neighbor IDs directly from the store and skip edge properties. PageRank can divide a hub's outgoing edges among workers. With `--scan_tile_grain=true`, CC, PPR, and PageRank can use edge counts sampled during ingestion to choose how many source vertices a worker takes at a time.
- **Online Checkpointing with Concurrent Reads and Writes** ([checkpoint test](test/test_online_checkpoint.cpp))
  `OnlineCheckpoint()` briefly gates writers to rotate the MemTable and register a snapshot. Writers resume before the checkpoint finishes flushing, and the call returns a durable sequence for repeatable reads. After `ReleaseCheckpoint()`, subsequent bucket merges can reclaim obsolete versions.

---

## Single-Machine Benchmark

All measurements compare commit `3bffc55` (`This engine`) against the corresponding LSMGraph baselines across three real-world graphs: **it-2004** (41.3M vertices, 1.15B edges), **Friendster** (68.3M vertices, 2.59B edges), and **UK-2007** (105.2M vertices, 6.60B edges).

### Ingestion & Weighted Point Lookups

| Dataset (RAM cap) | Engine | Ingest + maint. (s) | First-pass QPS | First-pass P99 (ms) | Replay QPS | Replay P99 (ms) |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| it-2004 (34 GiB) | **This engine** | **1,172.98** | **124,362** | **0.718** | **3,125,229** | **0.008** |
| it-2004 (34 GiB) | LSMGraph baseline | 2,087.35 | 19,153 | 2.851 | 19,578 | 2.775 |
| Friendster (55 GiB) | **This engine** | **4,658.27** | **48,518** | **0.913** | **1,422,025** | **0.242** |
| Friendster (55 GiB) | LSMGraph baseline | 8,227.83 | 8,694 | 9.344 | 8,710 | 9.163 |
| UK-2007 (115 GiB) | **This engine** | **23,888.92** | **42,839** | **1.030** | **625,521** | **0.462** |
| UK-2007 (115 GiB) | LSMGraph baseline\* | 35,820.22 | 6,701 | 7.493 | 6,742 | 7.500 |

### Graph Analytics (2-Run Mean, Seconds)

| Dataset | Engine | BFS (s) | SSSP (s) | CC (s) | PPR (s) | PageRank (s) | 1-hop (s) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| it-2004 | **This engine** | **15.05** | **30.90** | **81.13** | **14.76** | **84.80** | **0.122** |
| it-2004 | LSMGraph baseline | 51.31 | 197.75 | 114.73 | 19.05 | 134.88 | 1.232 |
| Friendster | **This engine** | **59.47** | **224.38** | **107.34** | **1,473.82** | **305.15** | **0.360** |
| Friendster | LSMGraph baseline | 156.56 | 887.44 | 166.08 | 2,752.14 | 501.62 | 5.964 |
| UK-2007 | **This engine** | **86.53** | **272.69** | **162.68** | **2,716.59** | **572.84** | **1.140** |
| UK-2007 | LSMGraph baseline\* | 112.24 | 722.26 | 183.47 | 4,154.04 | 755.02 | 12.819 |

*\*On UK-2007, the LSMGraph baseline reclaimed retired write buffers during maintenance and ran BFS last.*

### Experimental Protocol & Auditability

- **Environment.** Each engine ran on a dedicated host with one fresh database per dataset, 8 writer threads, and 16 reader threads. Each run was restricted to logical CPUs 0–15, with swap disabled, jemalloc 5.2.1, and 128 KiB disk read-ahead. Memory caps were 34 GiB (it-2004), 55 GiB (Friendster), and 115 GiB (UK-2007).
- **Ingestion timing.** The reported time sums the two write phases (80% then 20% of input edges) and their maintenance. It includes the degree-aware engine's sampling overhead. Input loading and initialization were timed separately.
- **Read workloads.** Each database ran every graph workload twice. PageRank used five iterations per pass. Each 1-hop pass expanded the same fixed set of source vertices for both engines: 41,291 on it-2004, 68,349 on Friendster, and 105,153 on UK-2007. After the graph workloads, each engine served 500,000 weighted lookups over existing edges and then replayed the same trace.
- **Correctness checks.** BFS, SSSP, and CC were checked against reference digests. PPR and PageRank scores were checked per vertex with a floating-point tolerance. The 1-hop check compared neighbor counts and hashes at the sampled source vertices. Each point lookup was checked against the expected edge weight.
- **Benchmark archive.** The engine run is `20261125-ours-source-tile-three`. The baseline runs are `20261123-graph5-six-r1` for it-2004 and Friendster and `20261125-lsmgraph-uk2007-retired-arenas-r1` for UK-2007. The per-pass figures below come from the six corresponding `result.json` files. [Per-pass results](#per-pass-results)

### Per-pass results

<details>
<summary>Show the two measurements behind each algorithm mean and both lookup passes (CSV)</summary>

Algorithm times are wall-clock seconds. Point lookup throughput is in queries per second and P99 latency is in nanoseconds. Pass 2 of the point workload replays pass 1.

```csv
dataset,engine,pass,bfs_s,sssp_s,cc_s,ppr_s,pagerank_s,one_hop_s,point_qps,point_p99_ns
it-2004,degree-aware,1,14.891638,30.834453,81.090217,14.474113,84.932068,0.230753,124362.28,718111
it-2004,degree-aware,2,15.201984,30.968973,81.174617,15.036179,84.671040,0.013157,3125228.94,8427
it-2004,lsmgraph,1,60.051952,197.337148,116.020319,18.829219,134.859953,2.450562,19153.19,2850828
it-2004,lsmgraph,2,42.563658,198.160073,113.449290,19.279266,134.893223,0.013450,19578.02,2774887
friendster,degree-aware,1,60.407500,224.515616,107.517648,1473.653462,305.425267,0.693549,48517.76,912588
friendster,degree-aware,2,58.538447,224.252654,107.165264,1473.981582,304.880947,0.025880,1422025.39,241552
friendster,lsmgraph,1,172.854611,885.844172,165.632319,2750.000081,503.069381,6.375517,8693.54,9343637
friendster,lsmgraph,2,140.272390,889.037843,166.518467,2754.289577,500.171602,5.552314,8710.19,9162591
uk-2007,degree-aware,1,86.599337,272.055901,162.580823,2713.639620,573.755090,2.224319,42838.81,1030176
uk-2007,degree-aware,2,86.456392,273.333733,162.781195,2719.539682,571.919454,0.054937,625521.48,461793
uk-2007,lsmgraph,1,112.624660,725.281645,177.890168,4179.369252,764.234182,13.043597,6701.18,7492556
uk-2007,lsmgraph,2,111.864542,719.239428,189.057217,4128.715818,745.810731,12.595069,6741.78,7500436
```

</details>

---

## Dependencies

The default x86-64 Linux build requires CMake 3.10+, Make, a C++17 compiler with OpenMP, `gflags`, `TBB`, and `tcmalloc`. The single-machine benchmark runs above used `jemalloc 5.2.1`. See [CMakeLists.txt](CMakeLists.txt) for full build options.

## Build & Quick Verification

From the repository root, build the project and run three fast, dataset-free regression checks covering zero-copy bucket iteration, topology-only BFS, and source-tile scan scheduling:

```bash
mkdir -p build
cd build
cmake .. -DCMAKE_BUILD_TYPE=Release
cmake --build . -- -j"$(nproc)"
ctest -R '^(bucket-disjoint-runs|bfs-topology-correctness|scan-tile-workload)$' --output-on-failure
```

The standalone `lsm_test` example uses a single application thread for its edge writes and point reads. It opens `/data/lsmgraph_data/compaction_test`. Run it from the build directory. [Example source](test/lsm_test.cpp)

```bash
./lsm_test -max_subcompactions=8 -thread_num=1 -shuffle_edge=true \
  -memtable_num=2 -support_mulversion=1 -test_times=1 -read_p=10000 \
  -reserve_node=1 -khop=2 -khop_num=1000 -ppr_threshold=0.0001 \
  -ppr_maxstep=50 -source=0
```

## Regression Test Suite

The full CTest suite generates its own fixtures and runs without external datasets. Run it from the build directory after changes to the storage path, buckets, iterators, scheduling, or compaction:

```bash
ctest --output-on-failure
```

| CTest name | What it verifies |
| --- | --- |
| `maintenance-io` | Logical maintenance I/O and write-amplification accounting |
| `small-vertex-layer-stats` | Small-vertex layer distribution statistics |
| `three-layer-whole-file-compaction` | Three-layer whole-file compaction to the bottom level |
| `cache-*` | SST data cache lifecycle and preload under small FD limits |
| `cache-reload-integration` | SST cache reload and read-state recovery |
| `bucket-read-path` | Large-vertex bucket reads across fragmented chains and consolidation (see below) |
| `bucket-snapshot` | Bucket checkpoint retention, release, and snapshot iteration |
| `bucket-disjoint-runs` | Zero-copy read of disjoint bucket runs and reader-pinned file lifetime (see below) |
| `bucket-parts` | Source-range bucket parts and bounded chain merges |
| `snapshot-cut` | Snapshot sequence cut visibility semantics |
| `bfs-topology-correctness` | BFS results with topology-only iteration |
| `sssp-frontier-correctness` | SSSP frontier scheduling correctness |
| `scan-tile-workload` | Concurrent sampling of source ranges and adaptive scan-granularity selection |

### Bucket Read Path & Zero-Copy Lifetime Tests

`bucket-read-path` ([test/test_bucket_read_path.cpp](test/test_bucket_read_path.cpp)) builds a graph with a high-degree vertex written over six checkpoints with overwrites so every bucket holds a base plus five deltas, then validates every read against a reference adjacency map:

1. **Fragmented chains.** Both read APIs must return the expected latest edge set and properties without duplicate destinations. The test also checks iterator results at every retained checkpoint and verifies that the iterator visits destinations in strictly ascending order.
2. **Read-driven compaction**: with `--bucket_read_compaction` enabled, repeated reads must trigger at least one compaction (`MaintenanceStats::bucket_read_triggered_compactions`), while reads stay exact before and after.
3. **Consolidated layout**: after `ConsolidateLargeVertices()`, each bucket holds a single file and reads take the `dst`-disjoint fast path; results are verified again.

`bucket-disjoint-runs` ([test/test_bucket_disjoint_runs.cpp](test/test_bucket_disjoint_runs.cpp)) validates zero-copy iteration over large vertices. When every bucket run of a source vertex covers a disjoint `dst` range, the iterator walks runs in place instead of copying all edges into a deduplicated buffer. The test spreads one hub across 64 buckets with overwrites, deletes, and a retained checkpoint, verifying that latest and snapshot reads use the zero-copy path (`iter_disjoint_runs`) while overlapping unflushed buffers or flushed deltas fall back cleanly to the copying path (`iter_materialized`).

Bucket SST files are pinned by every reader that captures them (iterators for their lifetime; vector and point reads for the call). A compaction retires replaced files, and a retired file is unmapped and unlinked only after its last reader unpins it. `bucket-disjoint-runs` holds a zero-copy iterator across a compaction of every bucket and verifies that its view remains readable, replaced files survive until the iterator is destroyed, and those files are deleted afterward.

---

## Storage Internals & Runtime Flags

### Cumulative Maintenance I/O

`LSMGraph::GetMaintenanceStats()` exposes `memtable_l0`, `leveled[L]` (destination levels 1 through 4), `bucket_flush`, `bucket_compaction`, and `whole_file_compaction`. Each source reports `read_bytes`, `write_bytes`, and `count` for the lifetime of the open store (counters are not persisted across reopen):

- `read_bytes` sums the sizes of distinct input `.sst` and `.sst_p` files per merge, plus—for small vertices copied down from other levels—only the copied vertex's edge-body and property slice. Parallel L0 subcompactions count each input once for the parent merge.
- `write_bytes` includes both files of every SST pair, including files later replaced or deleted.
- `count` records completed flush/merge jobs (one job per bucket for bucket flush/merge), not output file counts. Metadata-only level moves and empty/no-op compactions are excluded. All metrics reflect logical file bytes rather than device I/O or cache-miss counts.

The write-phase summary in `test_read_write` emits `[WRITE_PHASE_IO]` followed by a JSON object with all sources and totals. `input_edge_bytes` equals inserted input edges × two `VertexId_t` values (16 bytes/edge in this build, excluding generated properties and text formatting), and `write_amplification` is total cumulative SST-pair output bytes divided by `input_edge_bytes` (or `null` for empty input). Sample statistics only after draining maintenance to compare complete write phases. Verify accounting regressions with:

```bash
ctest -R 'maintenance-io|three-layer-whole-file-compaction' --output-on-failure
```

### Large-Vertex Bucket Compaction Flags

- `--bucket_delta_threshold=N` (default `4`): compact a bucket once it accumulates `N` delta files.
- `--bucket_read_compaction` (default `false`): rent-or-buy compaction rule that also compacts a bucket once fragmented reads (a `src` spanning two or more files in the bucket) have re-merged `--bucket_read_compaction_ratio` (default `1.0`) times the bucket's stored edges.
- `--bucket_compaction_interval_ms` (default `5000`): background compaction check interval.

### Bucket Snapshot Retention Policy

`OnlineCheckpoint()` registers its returned cut for bucket version retention. Relative to the oldest unreleased cut, bucket compaction preserves all versions newer than that cut plus the newest version at or before it (including deletion markers). Versions of each `dst` are stored adjacently in descending sequence order across flushes, in-memory bucket buffers, single-file snapshot reads, and materialized multi-file reads.

Once all readers of a cut finish, call `ReleaseCheckpoint(cut)`. Repeated or unknown releases are ignored. Registration is keyed by distinct cut value (not reference-counted), so callers sharing a cut must coordinate release. With no retained cuts, compaction retains only the newest version per `dst`. Release does not eagerly trigger compaction; obsolete history is reclaimed during the next normal base+delta merge. Unreleased checkpoints can increase SST size and maintenance work, and registrations are scoped to the open store instance (not restored on reopen). This policy applies to bucket compaction and does not alter the separate-delete behavior of ordinary LSM compaction.

Verify snapshot retention regressions with:

```bash
ctest -R 'bucket-snapshot|bucket-read-path' --output-on-failure
```

> `get_sequence()` returns a sequence that covers completed writes, including writes to hubs while the MemTable is live. Concurrent writers may still use reserved sequence numbers at or below that value, so reads at the same value can change. Use `OnlineCheckpoint()` for a repeatable snapshot. [API contract](core/LSMGraph.h)

---

## Online Checkpoint & Terminal Seal

`LSMGraph::OnlineCheckpoint()` waits for active writers to finish, rotates the MemTable, and registers an inclusive sequence cut. Reads and writes can continue while the old small-vertex MemTable and large-vertex bucket snapshots flush. The call returns once the cut is durable. Pass the returned sequence to `get_edges(src, returned_sequence)` for repeatable snapshot reads, and call `ReleaseCheckpoint(returned_sequence)` once the cut is no longer needed.

`SaveLargeMemTable()` remains the terminal seal path. When `--release_write_memory=true`, it may release MemTable and bucket write arenas, so callers must not resume writes afterward. Applications requiring continuous read/write service should use `OnlineCheckpoint()`.

Build and run the concurrent online checkpoint regression on Linux:

```bash
make -j$(nproc) test_online_checkpoint
./test_online_checkpoint \
  --large_vertex=64 \
  --memtable_num=4 \
  --thread_num=4 \
  --bucket_count=8 \
  --bucket_buffer_capacity=16
```

Run the parameterized full-dataset concurrent read/write checkpoint benchmark:

```bash
./test_online_checkpoint \
  --checkpoint_use_dataset=true \
  --dataset_path=/data/it-2004.b \
  --db_path=/data/lsmg-online-checkpoint \
  --mmap_path=/data/lsmg-online-checkpoint/block.mmap \
  --large_vertex=3223 \
  --memtable_num=4 \
  --thread_num=16 \
  --checkpoint_writer_threads=8 \
  --checkpoint_reader_threads=8 \
  --checkpoint_batch_size=10000 \
  --checkpoint_interval_edges=100000000 \
  --checkpoint_verify_samples=10000
```

Useful flags: `--checkpoint_max_edges=N` caps a smoke run to the first `N` edges (`0` = full dataset); `--checkpoint_interval_edges=0` disables intermediate checkpoints while still running one final online checkpoint; `--checkpoint_max_count=N` bounds the number of intermediate checkpoints. Output reports write throughput (DPS), concurrent read QPS, per-checkpoint latency and sequence cut, and sampled point-read verification failures.
