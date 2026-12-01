#include "core/flags.h"

#include <gflags/gflags.h>


DEFINE_bool(OPEN_SSTDATA_CACHE, true, "load sstable to mmap file");
DEFINE_bool(LOAD_OLD_DATA, false, "load old sstdata before running");
DEFINE_bool(open_rw_concurrent, false, "open read and write concurrent");
DEFINE_bool(directed, true, "if directed graph is ture, else false");
DEFINE_bool(shuffle_edge, true, "if shuffle_edge");
DEFINE_double(fresh_rate, 1, "the freshness of the queried dataset");

DEFINE_string(get_edges_type, "iterator", "vector/iterator: return type of test_edges()");
DEFINE_string(dataset_name, "google", "dataset name");
DEFINE_string(dataset_path, "/data/path", "path of data");
DEFINE_string(db_path, "/mnt/c/Users/BrinBiog/Desktop/Work/大度点/Db", "path of database store data");
DEFINE_string(alg_app, "bfs", "graph algorithm name");
DEFINE_string(mmap_path, "", "Legacy block-cache path, retained for command-line compatibility");

DEFINE_uint32(max_subcompactions, 1, "max_subcompactions thread num");
DEFINE_uint32(l0_compact_threshold, 0,
              "L0 compaction trigger threshold in files; the whole level "
              "ladder (L1/L2/...) scales by the same factor to keep the "
              "level-to-level ratio. 0 = use the default (2 files). Larger "
              "values batch more L0 files per parallel subcompaction.");
DEFINE_uint32(multi_level_merge_degree, 5, "multi level merege small degree vertex's degree");
DEFINE_uint32(thread_num, 1, "app thread num");
DEFINE_uint32(memtable_num, 8, "memtable num");
DEFINE_uint32(khop, 1, "khop num");
DEFINE_uint32(khop_num, 1000, "khop query num");
DEFINE_uint64(khop_seed, 0, "deterministic khop source seed");
DEFINE_uint32(test_times, 1, "khop num");
DEFINE_uint64(read_p, 10, "read edges of 1/p all edges");
DEFINE_bool(read_src_filter, false,
            "only query edges whose src is in [read_src_begin, read_src_end] "
            "(large-vertex read specialization test)");
DEFINE_uint64(read_src_begin, 0, "lower bound of src id for read_src_filter");
DEFINE_uint64(read_src_end, 0, "upper bound of src id for read_src_filter");
DEFINE_uint32(del_rate, 0, "delete edges of 1/p all edges");
DEFINE_uint32(reserve_node, 0, "reserve node num of skiplist");
DEFINE_double(ppr_threshold, 0.001, "ppr");
DEFINE_uint32(ppr_maxstep, 50, "ppr max run step");
DEFINE_uint64(source, 0, "source node of the app");

DEFINE_uint32(large_vertex, 50, "large degree vertex threshold");
DEFINE_bool(small_vertex_layer_stats, false,
            "Report quiescent small-vertex effective L1+ layers and indexed record weights outside algorithm timers");
DEFINE_string(small_vertex_layer_stats_path, "",
              "Optional append-only JSONL output for small_vertex_layer_stats");
DEFINE_bool(migrate_large_vertex, true,
            "move pre-promotion edges of large vertices into buckets before apps");
DEFINE_bool(bucket_only_read, true,
            "large-vertex iterators read buckets only after consolidation; set false to also read LSM (debug)");

DEFINE_bool(support_mulversion, true, "support multiple versions");
DEFINE_bool(release_write_memory, true,
            "after the write phase, drop write-phase SST mapped pages and "
            "bucket arenas to give the read phase headroom; set false to A/B");
DEFINE_bool(immediate_promotion, false,
            "A/B knob: count large-vertex promotion per edge with an atomic "
            "fetch_add instead of the batched thread-local map increment "
            "(default false = batched map, current behavior)");
DEFINE_uint32(release_sst_pages_interval_ms, 30000,
              "write-phase background reclaimer: every N ms, drop resident "
              "pages of mapped SSTs older than 3xN ms so the peak RSS stays "
              "under the memory cap; 0 disables (only active when "
              "release_write_memory is true and LOAD_OLD_DATA is false)");
DEFINE_bool(three_layer_file_compaction, false,
            "Experimental sealed write-end whole-SST compaction for small vertices on >=3 levels, to L4");
DEFINE_bool(three_layer_online, false,
            "Also run bounded three-layer whole-SST compaction jobs during the writes, in the "
            "compaction thread after each compaction cycle (writers keep running; readers must "
            "not run concurrently)");
DEFINE_uint32(three_layer_online_windows, 16,
              "Online three-layer: each cycle scans at most 1/windows of the vertex IDs for "
              "candidates (of the dirty ranges, or round-robin with --three_layer_trigger=scan)");
DEFINE_uint32(three_layer_online_budget_mb, 1024,
              "Online three-layer: L1-L3 input bytes one job selects at most (L4 overlap is added)");
DEFINE_uint64(three_layer_online_min_vertices, 20000,
              "Online three-layer: candidates a full scanned window needs before a job runs; a "
              "shorter slice (a dirty range) needs the same density");
DEFINE_string(three_layer_target, "deepest",
              "Where three-layer compaction puts a vertex: deepest (the deepest level it "
              "already occupies, usually L3) or bottom (always L4, the 2026-10-28 experiment)");
DEFINE_string(three_layer_merge, "borrow",
              "How one job merges a three-layer vertex: borrow (the whole files of its two "
              "deepest levels plus just its slices of the levels above, read without rewriting "
              "those files; it ends on one level), two (only its two deepest levels; it ends on "
              "two) or all (the whole files of every level it occupies)");
DEFINE_string(three_layer_trigger, "dirty",
              "Where online three-layer cycles look for candidates: dirty (the src ranges of "
              "recent L1->L2 compaction steps that overlap L3/L4, where vertices newly reach "
              "three levels), ahead (the L1 files the next L1->L2 steps will take) or scan "
              "(round-robin over all vertex IDs)");
DEFINE_uint32(three_layer_ahead_files, 0,
              "--three_layer_trigger=ahead: L1 files to look ahead of the compaction pointer "
              "(0 = max(current L0 files, the L0 trigger))");
DEFINE_string(compaction_pick, "pointer",
              "How L1+ compaction picks its input file: pointer (round-robin) or overlap (the "
              "L2+ file overlapping the most next-level data, so a step merges where a "
              "vertex's data is split across levels; costs extra writes)");
DEFINE_uint32(compaction_pick_l1_every, 0,
              "--compaction_pick=overlap: also pick by overlap on every Nth L1->L2 step "
              "(0 = L1->L2 keeps the pointer)");
DEFINE_uint32(three_layer_timeline_ms, 0,
              "During the writes, every this many ms (at a compaction cycle) sample 1/64 of the "
              "small vertices and print their layer distribution ([SMALL_VERTEX_LAYER_TIMELINE]); "
              "0 disables");
DEFINE_string(sssp_frontier_mode, "bucket",
              "SSSP scheduling: legacy in-place, snapshot rounds, or distance bucket priority");
DEFINE_uint32(sssp_bucket_width, 16, "Positive tentative-distance bucket width for SSSP bucket mode");
DEFINE_uint32(sssp_dynamic_chunk, 0, "Selected sources per dynamically claimed SSSP relaxation chunk; zero uses static owners");
DEFINE_bool(sssp_property_view, true, "Read iterator weights through a lifetime-bounded property view");
DEFINE_bool(point_use_bucket_fences, true, "Consult existing bucket point samples during exact lookup");
DEFINE_bool(point_bucket_fences, false, "Index every 256th bucket destination for exact point lookup");
DEFINE_bool(point_random_mmap, false, "Use separate MADV_RANDOM file mappings for point queries");
DEFINE_bool(point_file_fallback, false,
            "Diagnostic: after a mapped point lookup misses a level, re-read that level's range "
            "with open/read and report any edge found there ([POINT_FILE_FALLBACK])");
DEFINE_bool(raise_fd_limit, true,
            "raise the RLIMIT_NOFILE soft limit to the hard limit when a store opens");
DEFINE_bool(bfs_count_work, false, "Publish BFS rounds, actual source visits and scanned edges");
DEFINE_bool(diag_bfs_threads, false, "Collect frontier worker measurements for native iterator BFS");
DEFINE_uint32(bfs_dynamic_chunk_words, 0,
              "BFS frontier bitmap words per dynamically claimed chunk (64 vertices per word). "
              "Zero uses the existing static partition. Prefetch stays inside each claimed chunk.");
DEFINE_bool(diag_memory_objects, false, "Enable live memory ownership diagnostics");
DEFINE_bool(bfs_topology_only, false,
            "BFS iterator reads preserve snapshot/deletion selection but skip property materialization; other readers stay full");
DEFINE_bool(release_input_before_algorithms, false,
            "free the loaded input edges before the algorithms (10-29 behavior); "
            "false keeps them resident so the memory cap also limits the read phase");
DEFINE_string(sst_read_advice, "normal",
              "madvise hint for non-bucket SST mappings during the algorithms and "
              "point reads: normal (kernel read-around on faults) or random (one "
              "page per fault); restored to normal afterwards");
DEFINE_bool(frontier_prefetch, false,
            "BFS and SSSP (snapshot and bucket modes): each thread asks the kernel "
            "(madvise WILLNEED) for the L1+ edge-body pages of the frontier vertices "
            "ahead of its cursor, so the reads are exact and overlap instead of one "
            "synchronous fault at a time; results are unchanged");
DEFINE_bool(bfs_prefetch_large_vertices, true,
            "Include promoted vertices' bucket edge bodies in BFS frontier prefetch");
DEFINE_uint32(frontier_prefetch_sssp_gap_kb, 0,
              "frontier_prefetch in SSSP: the join distance used instead of "
              "frontier_prefetch_gap_kb. SSSP rounds are sparse, so joining reads "
              "mostly pages the round does not need (0 = adjacent runs only)");
DEFINE_bool(frontier_prefetch_properties, true,
            "frontier_prefetch in SSSP: also request the property pages that hold "
            "the weights of those vertices, one batch after their edge bodies");
DEFINE_uint32(cc_dynamic_chunk_words, 128, "64-vertex bitmap words per dynamic CC task");
DEFINE_uint32(ppr_dynamic_chunk_words, 128, "64-vertex bitmap words per dynamic PPR push task");
DEFINE_uint32(ppr_degree_chunk_vertices, 8192, "Vertices per dynamic PPR degree-scan task");
DEFINE_bool(khop_topology_only, false, "Read destinations and visibility metadata without edge properties in k-hop");
DEFINE_bool(scan_tile_grain, false, "Choose scan scheduling grain from sampled writes per source tile");
DEFINE_uint32(pagerank_vertex_chunk, 8192, "PageRank vertices per dynamic scheduling block");
DEFINE_uint32(pagerank_shard_edges, 0, "Visible edges per consolidated hub task; zero disables sharding");
DEFINE_bool(pagerank_bucket_prefetch, false, "Include bucket bodies in PageRank scan read-ahead");
DEFINE_bool(pagerank_worker_stats, false, "Report per-worker PageRank edges, finish times, CPU and faults");
DEFINE_uint32(frontier_prefetch_ahead, 8192,
              "frontier_prefetch: keep at least this many frontier vertices requested "
              "ahead of each thread's cursor");
DEFINE_uint32(frontier_prefetch_batch, 2048,
              "frontier_prefetch: frontier vertices looked up per request batch");
DEFINE_uint32(frontier_prefetch_gap_kb, 64,
              "frontier_prefetch: page runs of one batch closer than this are "
              "requested as one range (fewer, larger reads; the gap is read too)");
