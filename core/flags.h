#ifndef FLAGS_H
#define FLAGS_H

#include <gflags/gflags_declare.h>

DECLARE_bool(OPEN_SSTDATA_CACHE);
DECLARE_bool(LOAD_OLD_DATA);
DECLARE_bool(open_rw_concurrent);
DECLARE_bool(directed);
DECLARE_bool(shuffle_edge);
DECLARE_double(fresh_rate);
DECLARE_double(ppr_threshold);

DECLARE_string(get_edges_type);
DECLARE_string(dataset_name);
DECLARE_string(dataset_path);
DECLARE_string(db_path);
DECLARE_string(alg_app);
DECLARE_string(mmap_path);

DECLARE_uint32(max_subcompactions);
DECLARE_uint32(l0_compact_threshold);
DECLARE_uint32(multi_level_merge_degree);
DECLARE_uint32(thread_num);
DECLARE_uint32(memtable_num);
DECLARE_uint32(khop);
DECLARE_uint32(khop_num);
DECLARE_uint64(khop_seed);
DECLARE_uint32(test_times);
DECLARE_uint64(read_p);
DECLARE_bool(read_src_filter);
DECLARE_uint64(read_src_begin);
DECLARE_uint64(read_src_end);
DECLARE_uint32(del_rate);
DECLARE_uint32(reserve_node);
DECLARE_uint32(ppr_maxstep);
DECLARE_uint64(source);

DECLARE_uint32(large_vertex);
DECLARE_bool(small_vertex_layer_stats);
DECLARE_string(small_vertex_layer_stats_path);
DECLARE_bool(migrate_large_vertex);

DECLARE_bool(bucket_only_read);
DECLARE_bool(support_mulversion);
DECLARE_bool(release_write_memory);
DECLARE_bool(immediate_promotion);
DECLARE_uint32(release_sst_pages_interval_ms);
DECLARE_bool(three_layer_file_compaction);
DECLARE_bool(three_layer_online);
DECLARE_uint32(three_layer_online_windows);
DECLARE_uint32(three_layer_online_budget_mb);
DECLARE_uint64(three_layer_online_min_vertices);
DECLARE_string(three_layer_target);
DECLARE_string(three_layer_merge);
DECLARE_string(three_layer_trigger);
DECLARE_uint32(three_layer_ahead_files);
DECLARE_uint32(three_layer_timeline_ms);
DECLARE_string(compaction_pick);
DECLARE_uint32(compaction_pick_l1_every);
DECLARE_string(sssp_frontier_mode);
DECLARE_uint32(sssp_bucket_width);
DECLARE_uint32(sssp_dynamic_chunk);
DECLARE_bool(sssp_property_view);
DECLARE_bool(bfs_topology_only);
DECLARE_uint32(bfs_dynamic_chunk_words);
DECLARE_bool(point_bucket_fences);
DECLARE_bool(point_use_bucket_fences);
DECLARE_bool(point_random_mmap);
DECLARE_bool(point_file_fallback);
DECLARE_bool(raise_fd_limit);
DECLARE_bool(diag_bfs_threads);
DECLARE_bool(bfs_count_work);
DECLARE_bool(diag_memory_objects);
DECLARE_bool(release_input_before_algorithms);
DECLARE_string(sst_read_advice);
DECLARE_uint32(cc_dynamic_chunk_words);
DECLARE_uint32(ppr_dynamic_chunk_words);
DECLARE_uint32(ppr_degree_chunk_vertices);
DECLARE_bool(khop_topology_only);
DECLARE_bool(scan_tile_grain);
DECLARE_uint32(pagerank_vertex_chunk);
DECLARE_uint32(pagerank_shard_edges);
DECLARE_bool(pagerank_bucket_prefetch);
DECLARE_bool(pagerank_worker_stats);
DECLARE_bool(frontier_prefetch);
DECLARE_bool(bfs_prefetch_large_vertices);
DECLARE_bool(frontier_prefetch_properties);
DECLARE_uint32(frontier_prefetch_sssp_gap_kb);
DECLARE_uint32(frontier_prefetch_ahead);
DECLARE_uint32(frontier_prefetch_batch);
DECLARE_uint32(frontier_prefetch_gap_kb);
#endif  // FLAGS_H
