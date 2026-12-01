#include <cstdlib>
#include "core/lsmstore.h"

#include "src/MemTable.cpp"

#include "src/LargeMemTable.cpp"

#include "edge_iterator.h"

#include "src/file.cpp"

#include "core/flags.h"

#include "util/atomic.hpp"

#include <iterator>
#include <unordered_map>
#include <sys/mman.h>
#include <sys/resource.h>
#include <cstdlib>
#include <mutex>

#if defined(__GLIBC__)
#include <malloc.h>
#endif



namespace lsmgraph {



  // [cleaned garbled comment]

thread_local std::unordered_set<VertexId_t> EdgeIteratorTraverseOpt::threadLocalSet;



double query_time_mem = 0;

double query_time_file = 0;

double query_time_find_index = 0;

double query_time_find_edge = 0;

double query_time_find_property = 0;

double find_all_iterator = 0;

double compaction_time = 0;

double get_curr_version_time = 0;

double iterate_memtable = 0; // level-0 find

double iterate_level_0 = 0; // level-0 find

double iterate_level_1 = 0; // level-0 find

double iterate_find_first = 0; // level-0 find

double iterate_check_entry_valid = 0; // check_entry_valid

double put_memtable_time_per = -1; // insert to memtable time of each time

double put_memtable_time_sum = 0; // insert to memtable time


// Flushes and compactions still open several files at once, and a low
// inherited soft limit (1024 is a common default) is easy to reach on large
// graphs. Raise the soft limit to the hard limit once per process; pass
// --raise_fd_limit=false to run under the inherited limit.
static void RaiseDescriptorSoftLimit() {
  static std::once_flag once;
  std::call_once(once, [] {
    struct rlimit limit{};
    if (getrlimit(RLIMIT_NOFILE, &limit) != 0) return;
    const rlim_t before = limit.rlim_cur;
    if (FLAGS_raise_fd_limit && limit.rlim_cur < limit.rlim_max) {
      limit.rlim_cur = limit.rlim_max;
      if (setrlimit(RLIMIT_NOFILE, &limit) != 0) limit.rlim_cur = before;
    }
    std::cout << "[FD_LIMIT] soft_before=" << before
              << " soft=" << limit.rlim_cur << " hard=" << limit.rlim_max
              << " raise=" << FLAGS_raise_fd_limit << std::endl;
  });
}

// Background flushes and compactions run as thread-pool tasks whose futures
// nobody reads, so an exception thrown there used to vanish: the failed job
// stayed counted as pending and writers waited forever. Fail the process
// instead, with the cause in the log.
[[noreturn]] static void FailBackgroundTask(const char* task, const char* what) {
  std::cerr << "[BACKGROUND_FAILURE] task=" << task << " error=" << what
            << std::endl;
  std::abort();
}

template <class F>
static void RunBackgroundTask(const char* task, F&& work) {
  try {
    work();
  } catch (const std::exception& error) {
    FailBackgroundTask(task, error.what());
  } catch (...) {
    FailBackgroundTask(task, "unknown exception");
  }
}
LSMStore::LSMStore(const std::string &dir, const size_t max_vertex_num,

                   int thread_num, int memtable_num)

                   : worker_pool(thread_num),

                     vertex_id_(0),

                     memtabl_state_cv_(&mu_),

                     scan_tiles_(max_vertex_num, FLAGS_scan_tile_grain && !FLAGS_LOAD_OLD_DATA),
                     max_vertex_num_(max_vertex_num),

                     compactor_(fileMetaCache, dataDir, currentTime,

                                &level_0_mux_, l0_versionset_,
                                global_version_id_,

                                sstdata_manager_,

                                del_record_manager_,

                                sv_),

                     bucket_manager_(sstdata_manager_, file_handle_cache_, level_0_mux_, fileMetaCache),

                     l0_versionset_(new VersionSet(level_0_mux_)) {

    if(dir[dir.length()] == '/')

        dataDir = dir.substr(0, dir.length() - 1);

    else

        dataDir = dir;

    currentTime = 0;
    RaiseDescriptorSoftLimit();

    global_seq = 0;



    if (FLAGS_LOAD_OLD_DATA == false) {

      std::cout << " *clean up the old sstable file..." << std::endl;

      // clean up the old sstable file

      if (utils::dirExists(dataDir)) {

          int s = utils::rmdir(dataDir.c_str());

          assert(s != -1);

          std::cout << " delete: " << dataDir << " " << s << " file(s)." << std::endl;

      }

      utils::mkdir(dataDir.c_str());

      std::cout << " save dataDir=" << dataDir << std::endl;

      assert(utils::dirExists(dataDir));

      utils::mkdir((dataDir).c_str());

    }



    // init lock

    auto futex_allocater =

        std::allocator_traits<decltype(array_allocator)>::

        rebind_alloc<Futex>(array_allocator);

    vertex_futexes_ = futex_allocater.allocate(max_vertex_num_);

    // Lock-free large-vertex promotion tracking (see lsmstore.h): the state
    // array is sized to the max vertex id so the write path never needs a
    // lock or a resize. Value-initialized so counts/flags start at zero.
    vertex_state_ = new std::atomic<uint16_t>[max_vertex_num_]();



    auto rwlock_allocater =

        std::allocator_traits<decltype(array_allocator)>::

        rebind_alloc<RWLock_t>(array_allocator);

    vertex_rwlocks_ = rwlock_allocater.allocate(max_vertex_num_);



    auto vertex_max_level_allocater =

        std::allocator_traits<decltype(array_allocator)>::

        rebind_alloc<Level_t>(array_allocator);

    vertex_max_level_ = vertex_max_level_allocater.allocate(max_vertex_num_);



    // init level_index

    // size_t init_vertex_num = 1ul << 32;

    if (FLAGS_support_mulversion== false) {

      size_t real_vector_size = LEVEL_INDEX_SIZE * max_vertex_num_;

      auto levelIndex_allocater =

          std::allocator_traits<decltype(array_allocator)>

                                    ::rebind_alloc<LevelIndex>(array_allocator);

      vid_to_levelIndex_ = levelIndex_allocater.allocate(real_vector_size);

      printf(" levelIndex space: %.2fGB\n",

             (real_vector_size * sizeof(LevelIndex))

             /1024.0/1024/1024);

    } else {

      VertexId_t tmp_max_vertex_num = MMAP_INITIAL_SIZE >> 6; 

      if (FLAGS_LOAD_OLD_DATA == true) {

        std::string file_info_path = dataDir + "/file.info";

        std::ifstream file(file_info_path, std::ios::binary);

        file.read((char*)&tmp_max_vertex_num, sizeof(tmp_max_vertex_num));

        file.close();

        std::cout << " tmp_max_vertex_num=" << tmp_max_vertex_num << std::endl;

      }



      size_t real_vector_size = max_vertex_num_;

      #ifdef MMAP_LEVEL_INDEX

      vid_to_mullevelIndex_ 

          = MulLevelIndexSharedArray{dataDir, tmp_max_vertex_num}; // mmap size = vertex_num * 64B

      #elif defined(MMAP_DIFF_SIZE_LEVEL_INDEX)

      vid_to_mullevelIndex_ 

          = MulLevelIndexArrayWrapper{dataDir, tmp_max_vertex_num};

      #elif defined(MMAP_COLD_HOT_LEVEL_INDEX)

      vid_to_mullevelIndex_ 

          = MulLevelIndexWrapper{dataDir, tmp_max_vertex_num};

      #else

      auto levelIndex_allocater =  std::allocator_traits<decltype(array_allocator)>

                                 ::rebind_alloc<MulLevelIndex>(array_allocator);

      vid_to_mullevelIndex_ = levelIndex_allocater.allocate(real_vector_size);

      #endif

      printf(" levelIndex space: %.2fGB\n",

             (real_vector_size * sizeof(MulLevelIndex))

             /1024.0/1024/1024);

    }

    compactor_.init(vertex_futexes_, vid_to_levelIndex_,

                    vertex_rwlocks_,

                    vertex_max_level_,

#if defined(MMAP_DIFF_SIZE_LEVEL_INDEX) || defined(MMAP_COLD_HOT_LEVEL_INDEX)

                    &vid_to_mullevelIndex_

#else

                    vid_to_mullevelIndex_

#endif

                    );



    // init memtable

    memTable_list_.reserve(memtable_num);

    for (int i = 0; i < memtable_num; i++) {

      MemTable* tb = new MemTable(level_0_mux_, max_vertex_num, vertex_id_,

                                    vertex_futexes_,

                                    vertex_max_level_,

                                    l0_versionset_,

                                    compactor_, sv_, sstdata_manager_,

                                    del_record_manager_,

                                      global_version_id_);


      memTable_list_.emplace_back(tb);

      free_menTables.push(tb);

    }

    MemTable* mem = get_newmemTable();

    memTable_.store(mem, std::memory_order_release);

    mem->SetLive(true);

    mem->SetFid(__sync_fetch_and_add(&currentTime, 1));

    mem->SetStartTime(

      automic_get_global_seq(mem->GetMaxEdgeNum()));



  // LargeMemTable is legacy: all large-vertex writes go through
  // BucketManager, so no LargeMemTable instances are created (each one
  // pre-allocates a ~160MB NeighBors arena; memtable_num instances wasted
  // ~640MB at open).
    largeMemTable_.store(nullptr, std::memory_order_release);

    compactor_.SetMaintenanceCounters(&maintenance_io_);
    compactor_.SetAfterCompactionHook([this] { OnlineThreeLayerTick(); });
    compactor_.SetLevelStepHook([this](int level, VertexId_t first, VertexId_t last) {
      NoteLevelStep(level, first, last);
    });
    // Online three-layer jobs (and the layer timeline) run from the first
    // writes of a fresh store; the driver stops them when the writes end
    // (SetOnlineThreeLayer(false)).
    online_three_layer_.store(FLAGS_three_layer_online && FLAGS_support_mulversion &&
                              !FLAGS_LOAD_OLD_DATA && !FLAGS_open_rw_concurrent,
                              std::memory_order_release);
    write_phase_.store(!FLAGS_LOAD_OLD_DATA, std::memory_order_release);
    bucket_manager_.Initialize(max_vertex_num_, vertex_futexes_);
    bucket_manager_.SetMaintenanceCounters(&maintenance_io_);
    bucket_manager_.SetRetainedSequence(&min_retained_seq_);

    bucket_manager_.SetRuntime(dataDir, currentTime, &worker_pool);






    // Initialize BucketManager for large vertex delta management



    // init superversion

    l0_versionset_->VersionLock();

    std::shared_ptr<VersionAndMemTable> new_vm

        = std::make_shared<VersionAndMemTable>();

    new_vm->set_vs(l0_versionset_->GetCurrent());

    new_vm->insert_tb(mem);

    #ifndef VM_RW_LOCK

    std::atomic_store(&sv_.version_memtable, new_vm);

    #else

    {

      std::unique_lock w_lock(sv_.vm_rw_mtx);

      sv_.version_memtable = new_vm;

    }

    #endif

    global_version_id_.fetch_add(1, std::memory_order_acquire);

    l0_versionset_->VersionUnLock();



    // init fileMetaCache

    fileMetaCache.reserve(MAX_LEVEL);

    for (int i = 0; i < MAX_LEVEL; i++) {

      // Recovered L0 files belong to the version consulted by point reads and iterators.
      if (i == 0 && FLAGS_LOAD_OLD_DATA && FLAGS_support_mulversion) {
        fileMetaCache.push_back(l0_versionset_->GetCurrent()->GetLevel0Files());
      } else {
        fileMetaCache.push_back(new std::vector<SSTableCache*>());
      }

    }



    // load old data for db

    if (FLAGS_LOAD_OLD_DATA == true) {

      std::cout << " *load fileMetaCache from existed SSTables..." << std::endl;



      std::string file_info_path = dataDir + "/file.info";

      std::ifstream file(file_info_path, std::ios::binary);



      // load fileMetaCache from existed SSTables

      if (file) {

        int levelNum = 0;

        int level_file_num = 0;

        uint64_t fid = 0;

        VertexId_t max_vertex_num = 0;

        file.read((char*)&max_vertex_num, sizeof(max_vertex_num));
        // file.info stores the next vertex ID plus one.
        vertex_id_.store(max_vertex_num > 0 ? max_vertex_num - 1 : 0);

        file.read((char*)&levelNum, sizeof(levelNum));

        std::cout << " levelNum=" << levelNum << std::endl;



        if (levelNum > 0) {

          for(int level = 0; level < levelNum; ++level) {

            // fileMetaCache.push_back(std::vector<SSTableCache*>());

            file.read((char*)&level_file_num, sizeof(level_file_num));

            // check if the level directory exists

            if (level_file_num > 0) {

              for(int j = 0; j < level_file_num; ++j) {

                file.read((char*)&fid, sizeof(uint64_t));

                std::string tableName = std::to_string(fid) + ".sst";

                std::cout << " load level=" << level

                          << " file=" << (dataDir + "/" + tableName) << std::endl;

                SSTableCache* curCache = new SSTableCache(dataDir + "/"

                                          + tableName, sstdata_manager_);

                uint64_t curTime = (curCache->header).timeStamp;

                if (level == 0) {
                  // The on-disk header lacks the MemTable's starting sequence. Individual
                  // records still carry their sequence and are filtered by the iterator.
                  curCache->seq_ = 0;
                  if (FLAGS_support_mulversion) curCache->Ref();  // The live Version holds its own reference.
                  for (size_t i = 0; i + 1 < curCache->indexes.size(); ++i)
                    vertex_max_level_[curCache->indexes[i].key] = 1;
                }
                if (level >= 1) {

                  // build file levelindex

                  for(int32_t i = 0; i < curCache->indexes.size() - 1; ++i) {

  // [cleaned garbled comment]

                    if (FLAGS_support_mulversion== false) {

                      int index_id = curCache->indexes[i].key * LEVEL_INDEX_SIZE

                                  + level;

                      LevelIndex& findex = vid_to_levelIndex_[index_id];

                      uint64_t fid = curCache->header.timeStamp;

  // [cleaned garbled comment]

                      findex.set_fileID(fid);

                      findex.set_offset(curCache->indexes[i].offset);

                      findex.set_next_offset(curCache->indexes[i+1].offset);

                    } else {

                      int index_id = curCache->indexes[i].key; 

#if defined(MMAP_DIFF_SIZE_LEVEL_INDEX)
                      // The in-memory vid -> slot directory is rebuilt at open;
                      // persisted mmap bytes alone cannot restore this lookup.
                      int old_count = 0;
                      char* old_ptr = vid_to_mullevelIndex_.get_level_index_ptr_by_vid(
                          index_id, old_count);
                      int slot = 0;
                      for (; slot < old_count; ++slot) {
                        MulLevelIndexWithDiffSize old_index(old_ptr, old_count);
                        if (old_index.get_level_id(slot) == static_cast<uint32_t>(level)) {
                          old_index.set_level_data(slot, level, curTime,
                              curCache->indexes[i].offset, curCache->indexes[i + 1].offset);
                          break;
                        }
                      }
                      if (slot == old_count) {
                        VertexId_t array_id = 0;
                        char* ptr = vid_to_mullevelIndex_.get_new_level_index_ptr_by_vid_and_level_num(
                            index_id, old_count + 1, array_id);
                        MulLevelIndexWithDiffSize restored(ptr, old_count + 1);
                        restored.set_min_level_0_fid(0);
                        for (int n = 0; n < old_count; ++n) {
                          MulLevelIndexWithDiffSize old_index(old_ptr, old_count);
                          restored.set_level_data(n, old_index.get_level_id(n), old_index.get_fileID(n),
                              old_index.get_offset(n), old_index.get_next_offset(n));
                        }
                        restored.set_level_data(old_count, level, curTime,
                            curCache->indexes[i].offset, curCache->indexes[i + 1].offset);
                        if (old_count > 0) vid_to_mullevelIndex_.recycle_array_id(index_id, old_count);
                        vid_to_mullevelIndex_.set_level_num_by_vid(index_id, old_count + 1);
                        vid_to_mullevelIndex_.set_array_id_by_vid(index_id, array_id);
                      }
                      vertex_max_level_[index_id] = std::max<int>(vertex_max_level_[index_id], level + 1);
#elif defined(MMAP_COLD_HOT_LEVEL_INDEX) || defined(MMAP_LEVEL_INDEX)
#else 

                      MulLevelIndex& findex = vid_to_mullevelIndex_[index_id];

                      uint64_t fid = curCache->header.timeStamp;

  // [cleaned garbled comment]

                      findex.set_fileID(level, fid);

                      findex.set_offset(level, curCache->indexes[i].offset);

                      findex.set_next_offset(level,

                                             curCache->indexes[i+1].offset);

#endif

                    }

                  }

                  vector<Index>().swap(curCache->indexes);

                }

                fileMetaCache[level]->push_back(curCache);

                if(curTime > currentTime)

                  currentTime = curTime;

              }

              if (level == 0) {

                // make sure the timeStamp of cache is decending

                std::sort(fileMetaCache[level]->begin(),

                          fileMetaCache[level]->end(),

                          cacheTimeCompare);

              } else {

                std::sort(fileMetaCache[level]->begin(),

                          fileMetaCache[level]->end(),

                          cacheKeyCompare);

              }

            }
            // An empty L0 does not mean deeper compacted levels are empty.
            // Keep reading every level's count and file IDs from file.info.

          }

        } else {

          utils::mkdir((dataDir).c_str());

          // fileMetaCache.reserve(MAX_LEVEL);

          // fileMetaCache.push_back(std::vector<SSTableCache*>());

        }

        file.close();

      } else {

        utils::mkdir((dataDir).c_str());

        // fileMetaCache.reserve(MAX_LEVEL);

        // fileMetaCache.push_back(std::vector<SSTableCache*>());

      }

      currentTime++;

      std::cout << "finish load head and index of each SSTableCache!!!"

                << std::endl;

      // ===== Recover bucket-managed large-vertex SSTs (base + delta chains) =====
      bucket_manager_.LoadManifest(dataDir);
      {
        std::unique_lock<std::shared_mutex> lk(large_vertex_set_mtx_);
        bucket_manager_.CollectLargeVertices(large_vertex_set_);
        // Rebuild the lock-free write-path flags from the recovered set.
        for (VertexId_t v : large_vertex_set_) {
          vertex_state_[v].store(kLargeVertexFlagBit,
                                 std::memory_order_relaxed);
        }
      }
      std::cout << " recovered large_vertex_set_.size()="
                << large_vertex_set_.size() << std::endl;

    }



    // print config:

    std::cout << "-------------------------config------------------------------"

              << std::endl;

    std::cout << "MAX_TABLE_SIZE=" << MAX_TABLE_SIZE << std::endl;

    std::cout << "MAX_LEVEL=" << MAX_LEVEL << std::endl;

    std::cout << "BODY_BUFFER_SIZE=" << BODY_BUFFER_SIZE << std::endl;

    std::cout << "PROPERTY_BUFFER_SIZE=" << PROPERTY_BUFFER_SIZE << std::endl;

    std::cout << "MAX_EFILE_SiZE=" << MAX_EFILE_SiZE << std::endl;

    std::cout << "MAX_INDEX_NUM=" << MAX_INDEX_NUM << std::endl;

    std::cout << "LEVEL_FILE_RATIO=" << LEVEL_FILE_RATIO << std::endl;

    // Iterate over all GFlags variables and output their names and values

    std::vector<google::CommandLineFlagInfo> all_flags;

    GetAllFlags(&all_flags);

    for (const gflags::CommandLineFlagInfo& flag_info : all_flags) {

        std::cout << "FLAGS_" << flag_info.name

                  << "=" << flag_info.current_value << std::endl;

    }

    std::cout << "-------------------------------------------------------------"

              << std::endl;

    std::cout << "--------------------size-------------------------------------"

              << std::endl;

    std::cout << " sizeof(Futex)=" << sizeof(Futex) << std::endl;

    std::cout << " sizeof(RWLock_t)=" << sizeof(RWLock_t) << std::endl;

    std::cout << " sizeof(LevelIndex)=" << sizeof(LevelIndex) << std::endl;

    std::cout << " sizeof(MulLevelIndex)=" << sizeof(MulLevelIndex) << std::endl;

    std::cout << " sizeof(SSTableCache)=" << sizeof(SSTableCache) << std::endl;

    std::cout << " sizeof(Edge)=" << sizeof(Edge) << std::endl;

    std::cout << " sizeof(NeighBors)=" << sizeof(NeighBors) << std::endl;

    std::cout << "-------------------------------------------------------------"

              << std::endl;

    // Start only after recovery and all storage metadata are fully published.
    // Starting beside SetRuntime above can wake the timer while construction is
    // still rebuilding the bucket manifest and large-vertex set.
    bucket_manager_.StartCompactionTimer(dataDir, currentTime);

    // Write-phase SST page reclaimer: periodically drop resident pages of
    // old/cold mapped SSTs so the peak RSS stays under the memory cap (the
    // read phase re-faults only its working set; ReleaseWritePhaseMemory
    // drops the rest). Exits as soon as the write phase is released.
    if (FLAGS_release_write_memory &&
        FLAGS_release_sst_pages_interval_ms > 0 &&
        FLAGS_LOAD_OLD_DATA == false) {
      std::cout << " [SSTPageReclaimer] interval_ms="
                << FLAGS_release_sst_pages_interval_ms << std::endl;
      sst_page_release_stop_.store(false, std::memory_order_relaxed);
      sst_page_release_thread_ = std::thread([this]() {
        const auto interval =
            std::chrono::milliseconds(FLAGS_release_sst_pages_interval_ms);
        const auto max_age =
            std::chrono::milliseconds(FLAGS_release_sst_pages_interval_ms * 3);
        std::unique_lock<std::mutex> wait_lock(sst_page_release_mu_);
        while (!sst_page_release_stop_.load(std::memory_order_acquire)) {
          if (sst_page_release_cv_.wait_for(
                  wait_lock, interval, [this]() {
                    return sst_page_release_stop_.load(
                               std::memory_order_acquire) ||
                           memtable_released_.load(std::memory_order_acquire);
                  })) {
            break;  // Seal/release wakes the thread immediately.
          }
          wait_lock.unlock();
          sstdata_manager_.release_idle_pages(max_age);
          wait_lock.lock();
        }
      });
    }

}



VertexId_t LSMStore::new_vertex(bool use_recycled_vertex) {

  VertexId_t vertex_id = vertex_id_.fetch_add(1, std::memory_order_relaxed);



  // Initialize all resources related to this vertex

  // must be initialized manually

  if (FLAGS_support_mulversion== false) {

    for (int level_id = 0; level_id < LEVEL_INDEX_SIZE; level_id++) {

      vid_to_levelIndex_[vertex_id * LEVEL_INDEX_SIZE + level_id].init();

    }

  } else if (FLAGS_LOAD_OLD_DATA == false) { 

#if defined(MMAP_DIFF_SIZE_LEVEL_INDEX) || defined(MMAP_COLD_HOT_LEVEL_INDEX) 

    vid_to_mullevelIndex_.init(vertex_id);

#else

    vid_to_mullevelIndex_[vertex_id].init();

#endif

  }

  vertex_futexes_[vertex_id].clear();



  if (FLAGS_LOAD_OLD_DATA == false) {

    vertex_max_level_[vertex_id] = -1;

  } else {

    vertex_max_level_[vertex_id] = MAX_LEVEL;

  }



  for (auto tb : memTable_list_) {

    tb->init_vertex_adjs(vertex_id);

  }

  for (auto tb : largeMemTable_list_) {

    tb->init_vertex_adjs(vertex_id);

  }

  return vertex_id;

}



void LSMStore::put_vertex(VertexId_t vertex_id, std::string_view data) {

  // ToDo:



}



LSMStore::~LSMStore() {

  StopSSTPageReclaimer();

  bucket_manager_.StopCompactionTimer();
  bucket_manager_.WaitForBackgroundWrites();
  // A buffered read phase can reach normal close with acknowledged bucket edges.
  if (!std::getenv("GRAPH5_EPHEMERAL_CLOSE") && bucket_manager_.BufferedEdgeCount() != 0) {
    bucket_manager_.FlushAll(dataDir, currentTime);
  }

  // [cleaned garbled comment]

    while (GetCompactionState()) {

      std::cout << " wait for the compaction to complete..." << std::endl;

      std::this_thread::sleep_for(std::chrono::seconds(1)); 

    }



    static_edge_distribution();



    std::cout << "vertex_id_=" << vertex_id_.load() << std::endl;



    if (FLAGS_support_mulversion== false) {

      int real_vector_size = vertex_id_.load() * LEVEL_INDEX_SIZE;

      printf(" @levelIndex space: %.2fGB\n",

             (real_vector_size * sizeof(LevelIndex))

             /1024.0/1024/1024);

    } else {

      int real_vector_size = vertex_id_.load();

      printf(" @levelIndex space: %.2fGB\n",

             (real_vector_size * sizeof(MulLevelIndex))

             /1024.0/1024/1024);

    }



    printf(" @Futex space: %0.2fGB\n", vertex_id_.load() * sizeof(Futex)

           /1024.0/1024/1024);

    printf(" @RWLock_t space: %0.2fGB\n", vertex_id_.load() * sizeof(RWLock_t)

           /1024.0/1024/1024);

    std::cout << " @sizeof(Edge): " << sizeof(Edge) << std::endl;

    std::cout << " @sizeof(MulLevelIndex): " 

              << sizeof(MulLevelIndex) << std::endl;

    std::cout << " @MAX_LEVEL: " << MAX_LEVEL << std::endl;

        std::cout << " @NeighBors: " << typeid(NeighBors).name() << std::endl;

    std::cout << " @EdgeIterator: " << typeid(EdgeIterator).name() << std::endl;

#ifdef OPT_MERGE_MULTI_LEVEL

    std::cout << " @MULTI_LEVEL: open" << std::endl;

#else

    std::cout << " @MULTI_LEVEL: close" << std::endl;

#endif

#ifdef FULL_FILE_INDEX

    std::cout << " @MMAP_LEVEL_INDEX: full_read_from_file" << std::endl;

#elif defined(MMAP_LEVEL_INDEX)

    std::cout << " @MMAP_LEVEL_INDEX: open_allmmap" << std::endl;

#elif defined(MMAP_DIFF_SIZE_LEVEL_INDEX)

    std::cout << " @MMAP_LEVEL_INDEX: open_diffsize" << std::endl;

#elif defined(MMAP_COLD_HOT_LEVEL_INDEX)

    std::cout << " @MMAP_LEVEL_INDEX: open_hot" << std::endl;

#else

    std::cout << " @MMAP_LEVEL_INDEX: close" << std::endl;

#endif

#ifdef USE_MADVISE

    std::cout << " @USE_MADVISE: open" << std::endl;

#endif

#ifdef MERGE_LARGE_VERTEX

    std::cout << " @MERGE_LARGE_VERTEX: open" << std::endl;

#endif

#ifdef USE_DIRECTEDIO

    std::cout << " @USE_DIRECTEDIO: open" << std::endl;

#else

    std::cout << " @USE_DIRECTEDIO: close" << std::endl;

#endif



    {

      std::cout << "-------------------- start count mem cost------------------"

                << std::endl;

      double all_mem_cost = 0;

      VertexId_t max_vertex_num = vertex_id_.load() + 1;



      // memtable

      double memtable_cost = 0;

     size_t max_edge_num = (MAX_TABLE_SIZE - HEADER_SIZE

                                       - SST_CAPACITY_RESERVE)

                                       / sizeof(EdgeBody_t);

      size_t skiplist = sizeof(NeighBors)

                        + (sizeof(Edge) + 8) * FLAGS_reserve_node; // reserve-node

      size_t a_memtable_size = max_edge_num * skiplist // all skiplist

                             + max_vertex_num * 8;

      memtable_cost = a_memtable_size * memTable_list_.size();



      // cache

      double fileMateCache_cost = 0;

      double level_0 = max_edge_num * sizeof(Index); // index

      fileMateCache_cost = level_0 * memTable_list_.size();



      // compaction

      double compact_cost = 1280 * (1 << 20);



      // lock

      double lock_cost = 0;

      lock_cost = max_vertex_num * sizeof(Futex)

                + max_vertex_num * sizeof(RWLock_t);



      // level_index

      double level_index_cost = 0;

      level_index_cost = max_vertex_num * sizeof(MulLevelIndex);



      all_mem_cost = memtable_cost

                   + fileMateCache_cost

                   + compact_cost

                   + lock_cost

                   + level_index_cost;

      printf(" @all_mem_cost: %0.3fGB\n", all_mem_cost/1024.0/1024/1024);

      printf("  memtable_cost: %0.3fGB\n", memtable_cost/1024.0/1024/1024);

      printf("  fileMateCache_cost: %0.3fGB\n",

             fileMateCache_cost/1024.0/1024/1024);

      printf("  compact_cost: %0.3fGB\n", compact_cost/1024.0/1024/1024);

      printf("  lock_cost: %0.3fGB\n", lock_cost/1024.0/1024/1024);

      printf("  level_index real cost: %0.3fGB\n", level_index_cost/1024.0/1024/1024);

      std::cout << "-------------------- end count mem cost--------------------"

                << std::endl;

    }



    MemTable* mem_ = memTable_.load(std::memory_order_relaxed);



    const bool discard_benchmark_tail = std::getenv("GRAPH5_EPHEMERAL_CLOSE") != nullptr;
    if (discard_benchmark_tail)
      std::cout << "[TAIL_CLOSE] active_edges=" << mem_->GetListLength() << " forced_flush=0" << std::endl;
    if(!discard_benchmark_tail && mem_->GetListLength() > 0) {

      std::cout << " save data before close db." << std::endl;

      mem_->save2eSSTable(dataDir, currentTime, fileMetaCache[0], &maintenance_io_.memtable_l0);

    }



    // save file information of every level

    if (FLAGS_LOAD_OLD_DATA == false) {

      if (FLAGS_support_mulversion == true) {

        // update version

        l0_versionset_->VersionLock();

        fileMetaCache[0] = l0_versionset_->GetCurrent()->GetLevel0Files();

        l0_versionset_->VersionUnLock();

      }



      std::string filename = dataDir + "/file.info";

      std::cout << "\nwrite to: " << filename << std::endl;

      std::ofstream outFile(filename, std::ios::binary | std::ios::out);



      int levelNum = fileMetaCache.size();

      int file_num = 0;

      VertexId_t max_vertex_num = vertex_id_.load() + 1;

      outFile.write(reinterpret_cast<char *>(&max_vertex_num), 

                    sizeof(max_vertex_num));

      outFile.write(reinterpret_cast<char *>(&levelNum), sizeof(levelNum));

      size_t offset_part_size = 0;

      for(int i = 0; i < levelNum; ++i) {

        int level_file_num = fileMetaCache[i]->size();

        outFile.write(reinterpret_cast<char *>(&level_file_num),

                      sizeof(level_file_num));

        for(auto it = fileMetaCache[i]->begin();

            it != fileMetaCache[i]->end(); ++it) {

//          lsmgraph::print_ssTable((*it)->path, 100000);

          offset_part_size += (*it)->header.index_size * sizeof(Index);

          outFile.write(reinterpret_cast<char *>(&(*it)->header.timeStamp),

                        sizeof(uint64_t));

          std::cout << "  level=" << i

                    << " minkey=" << (*it)->header.minKey

                    << " maxkey=" << (*it)->header.maxKey

                    << " fid=" << (*it)->header.timeStamp

                    << " ref=" << (*it)->Getref()

                    << " index_num=" << (*it)->header.index_size

                    << std::endl;

          ++file_num;

        }

        std::cout << " level_id=" << i

                  << " file_num=" << fileMetaCache[i]->size()

                  << std::endl;

      }

      std::cout << "@file_num: " << file_num << std::endl;

      std::cout << "@offset_part_size: " << offset_part_size << std::endl;

      outFile.close();

    }



    // save file information of every level

    {

      std::cout << "----------------- information of every level---------------"

                << std::endl;

      if (FLAGS_support_mulversion == true) {

        std::cout << "\ncurr_level0_version:" << std::endl;

        int file_num = 0;

        for (auto filemeta : *l0_versionset_->GetCurrent()->GetLevel0Files()) {

          std::cout << " level=" << 0

                    << " minkey=" << filemeta->header.minKey

                    << " maxkey=" << filemeta->header.maxKey

                    << " fid=" << filemeta->header.timeStamp

                    << " ref=" << filemeta->Getref()

                    << std::endl;

          ++file_num;

        }

        std::cout << " level_id=" << 0

                  << " file_num=" << file_num

                  << std::endl;

      }

    }



    // Drain every worker's read snapshot while the referenced tables and
    // versions still exist. OpenMP workers can be reused by the next store.
    read_views_.clear();
    sv_.version_memtable.reset();  // ~VersionAndMemTable runs here, while
                                   // memtables and the VersionSet are alive.

    // fileMetaCache[0] aliases the current Version's l0_filemetas_ vector.
    // The Version owns/unrefs those metas, so detach the alias: the delete
    // loop below must neither double-delete L0 metas nor iterate the
    // Version's vector after the Version itself is freed.
    fileMetaCache[0] = nullptr;

    for(auto it1 = fileMetaCache.begin(); it1 != fileMetaCache.end(); ++it1) {
        if (*it1 == nullptr) continue;
        for(auto it2 = (*it1)->begin(); it2 != (*it1)->end(); ++it2)
            delete (*it2);
    }



    for (auto tb : memTable_list_) {

      delete tb;

    }



    // clear file handle

    for (auto& f_handle : file_handle_cache_) {

      f_handle.second->close();

      delete f_handle.second;

      std::cout << " close file handle: " << f_handle.first << std::endl;

    }




    delete l0_versionset_;



    auto futex_allocater =

        std::allocator_traits<decltype(array_allocator)>::

        rebind_alloc<Futex>(array_allocator);

    futex_allocater.deallocate(vertex_futexes_, max_vertex_num_);

    delete[] vertex_state_;



    auto rwlock_allocater =

        std::allocator_traits<decltype(array_allocator)>::

        rebind_alloc<RWLock_t>(array_allocator);

    rwlock_allocater.deallocate(vertex_rwlocks_, max_vertex_num_);



    auto vertex_max_level_allocater =

        std::allocator_traits<decltype(array_allocator)>::

        rebind_alloc<Level_t>(array_allocator);

    vertex_max_level_allocater.deallocate(vertex_max_level_, max_vertex_num_);



    if (FLAGS_support_mulversion== false) {

      auto levelIndex_allocater =

          std::allocator_traits<decltype(array_allocator)>::

          rebind_alloc<LevelIndex>(array_allocator);

      levelIndex_allocater.deallocate(vid_to_levelIndex_, max_vertex_num_ *

                                    LEVEL_INDEX_SIZE);

    } else {

      #ifndef MMAP_LEVEL_INDEX

      #ifndef MMAP_DIFF_SIZE_LEVEL_INDEX

      #ifndef MMAP_COLD_HOT_LEVEL_INDEX

      auto levelIndex_allocater =

          std::allocator_traits<decltype(array_allocator)>

                                 ::rebind_alloc<MulLevelIndex>(array_allocator);

      levelIndex_allocater.deallocate(vid_to_mullevelIndex_, max_vertex_num_);

      #endif

      #endif

      #endif

    }



    #ifdef DEBUG_COST

    std::cout << "\nCount Time:" << std::endl;

    std::cout << "  save2eSSTable_time=" << MemTable::save2eSSTable_time << " sec" << std::endl;

    std::cout << "  put_flush_waite_time=" << MemTable::put_flush_waite_time << " sec" << std::endl;

    std::cout << "  put_memtable_time=" << MemTable::put_memtable_time << " sec" << std::endl;

    std::cout << "  put_memtable_time_per=" << put_memtable_time_per << " sec" << std::endl;

    std::cout << "  put_memtable_time_sum=" << put_memtable_time_sum << " sec" << std::endl;

    std::cout << "  query_time_mem=" << query_time_mem << " sec" << std::endl;

    std::cout << "  query_time_file=" << query_time_file << " sec" << std::endl;

    std::cout << "    query_time_find_index=" << query_time_find_index << " sec" << std::endl;

    std::cout << "    query_time_find_edge=" << query_time_find_edge << " sec" << std::endl;

    std::cout << "    query_time_find_property=" << query_time_find_property << " sec" << std::endl;

    std::cout << "    find_all_iterator=" << find_all_iterator << " sec" << std::endl;

    std::cout << "  compaction_time=" << compaction_time << " sec" << std::endl;

    std::cout << "  get_curr_version_time=" << get_curr_version_time << " sec" << std::endl;

    std::cout << "  iterate_memtable=" << iterate_memtable

              << " sec" << std::endl;

    std::cout << "  iterate_level_0=" << iterate_level_0 << " sec" << std::endl;

    std::cout << "  iterate_level_1=" << iterate_level_1 << " sec" << std::endl;

    std::cout << "  iterate_find_first=" << iterate_find_first << " sec" << std::endl;

    std::cout << "  iterate_check_entry_valid=" << iterate_check_entry_valid << " sec" << std::endl;

    #endif


    std::cout << "closed LSMStore." << std::endl;

}



static void Sleep(double t) {

  timespec req;

  req.tv_sec = (int) t;

  req.tv_nsec = (int64_t)(1e9 * (t - (int64_t) t));

  assert(req.tv_nsec >= 0);

  nanosleep(&req, NULL);

}

thread_local uint32_t LSMStore::tl_write_depth_ = 0;
thread_local uint32_t LSMStore::tl_writer_slot_ = 0;

void LSMStore::EnterWrite() {
  if (tl_write_depth_ != 0) {
    ++tl_write_depth_;
    return;
  }
  for (;;) {
    uint64_t epoch = write_gate_epoch_.load(std::memory_order_acquire);
    if ((epoch & 1u) != 0) {
      std::this_thread::yield();
      continue;
    }
    const uint32_t slot = static_cast<uint32_t>((epoch >> 1u) & 1u);
    active_writers_[slot].fetch_add(1, std::memory_order_acquire);
    if (write_gate_epoch_.load(std::memory_order_acquire) == epoch) {
      tl_writer_slot_ = slot;
      tl_write_depth_ = 1;
      return;
    }
    active_writers_[slot].fetch_sub(1, std::memory_order_release);
  }
}

void LSMStore::ExitWrite() {
  assert(tl_write_depth_ != 0);
  if (--tl_write_depth_ == 0) {
    active_writers_[tl_writer_slot_].fetch_sub(1,
                                               std::memory_order_release);
  }
}



void LSMStore::put_edge(VertexId_t src, VertexId_t dst,

                        const EdgeProperty_t &s){

  ScopedWriter writer(this);

  check_vertex_id(src);



  check_vertex_id(dst);
  scan_tiles_.observe(src, dst);

  // [cleaned garbled comment]

  // Hoisted so the promotion block below can reuse the routing decision
  // instead of loading vertex_state_ a second time per edge.
  bool is_large = false;

  if (FLAGS_large_vertex > 0) {
    // Lock-free routing: one relaxed load of the per-src large flag (set on
    // the rare threshold crossing in the promotion block below). The flag is
    // bit 63 of vertex_state_; the load also brings the edge count into the
    // same cache line for the promotion block that follows.
    is_large = (vertex_state_[src].load(std::memory_order_relaxed)
                & kLargeVertexFlagBit) != 0;

    if (is_large) {

      put_edge_in_largeMemTable(src, dst, s);

      return;

    }

  }





  Marker_t marker = false;

  // SequenceNumber_t seq = automic_get_global_seq();

  if (s == "~DELETED~") {

      marker = true;

  }



#ifdef WRITE_STALL

  AwaitWrite();

#endif



  int64_t remain_capacity = 0;



// /*

  MemTable* old_mem = memTable_.load(std::memory_order_acquire);

  {

    int64_t cur = old_mem->remain_capacity;

    while (cur > 0) {

      int64_t prev = __sync_val_compare_and_swap(&old_mem->remain_capacity, cur, cur - 1);

      if (prev == cur) { remain_capacity = cur; break; }

      cur = prev;

    }

  }

  auto timeout = std::chrono::milliseconds(10);

  while (remain_capacity <= 0) {

    std::unique_lock<std::mutex> locker(memtable_insert_mux_);

    old_mem = memTable_.load(std::memory_order_acquire);

    {

      int64_t cur = old_mem->remain_capacity;

      while (cur > 0) {

        int64_t prev = __sync_val_compare_and_swap(&old_mem->remain_capacity, cur, cur - 1);

        if (prev == cur) { remain_capacity = cur; break; }

        cur = prev;

      }

    }

    if (remain_capacity > 0) { break; }

  // [cleaned garbled comment]

    memtable_cv_.wait_for(locker, timeout);

    old_mem = memTable_.load(std::memory_order_acquire);

    {

      int64_t cur = old_mem->remain_capacity;

      while (cur > 0) {

        int64_t prev = __sync_val_compare_and_swap(&old_mem->remain_capacity, cur, cur - 1);

        if (prev == cur) { remain_capacity = cur; break; }

        cur = prev;

      }

    }

  }

//  */



/*

  // MemTable* old_mem = memTable_.load(std::memory_order_acquire);

  MemTable* old_mem = memTable_.load(std::memory_order_relaxed);

  remain_capacity = __sync_fetch_and_sub(&old_mem->remain_capacity, 1);

  // [cleaned garbled comment]

  while (remain_capacity <= 0) {

    MutexLock l(&mu_);

  // [cleaned garbled comment]

    old_mem = memTable_.load(std::memory_order_acquire);;

    remain_capacity = 

                    __sync_fetch_and_sub(&old_mem->remain_capacity, 1);

    if (remain_capacity > 0) {

      break;

    }

    memtabl_state_cv_.Wait();

    old_mem = memTable_.load(std::memory_order_acquire);;

    remain_capacity = 

                    __sync_fetch_and_sub(&old_mem->remain_capacity, 1);

  }

*/



  assert(remain_capacity > 0);

  size_t id = old_mem->GetMaxEdgeNum() - remain_capacity;

  SequenceNumber_t seq = old_mem->GetStartTime() + id;



  // insert edge

  old_mem->put_edge(src, dst, s, marker, seq, id);



  // [cleaned garbled comment]

  if (FLAGS_large_vertex > 0) {
    // Immediate, lock-free promotion counting (one relaxed fetch_add per
    // write). The batched variant could leave the final per-thread counts
    // unpublished, so borderline vertices stayed in the LSM and point queries
    // lost the bucket fast path (work14's immediate promotion migrated ~30M
    // edges vs <5M with batching). Count and flag share one uint64: a +1
    // fetch_add only touches the low 32 bits, fetch_or only sets bit 63.
    if (!is_large) {
      if (tl_pending_counts != nullptr && !FLAGS_immediate_promotion) {
        // Batch mode: defer the atomic RMW; put_edges_batch publishes the
        // accumulated per-src counts once at the end of the batch. When
        // --immediate_promotion=true this branch is skipped and every edge
        // does the atomic fetch_add below (A/B against the map increment).
        (*tl_pending_counts)[src]++;
      } else {
        uint16_t old = vertex_state_[src].fetch_add(
            1, std::memory_order_relaxed);
        if ((old & kLargeVertexFlagBit) == 0) {
          uint32_t c = (old & 0x7FFFu) + 1;
          if (c >= (uint32_t)FLAGS_large_vertex) {
            std::unique_lock<std::shared_mutex> lk(large_vertex_set_mtx_);
            if ((vertex_state_[src].load(std::memory_order_relaxed)
                 & kLargeVertexFlagBit) == 0) {
              vertex_state_[src].fetch_or(kLargeVertexFlagBit,
                                          std::memory_order_relaxed);
              large_vertex_set_.insert(src);
            }
          }
        }
      }
    }
  }





  if (remain_capacity > 1) {

    return ;

  }



  // Wait for all in-progress writes to complete

  {

    uint64_t expected = old_mem->GetMaxEdgeNum();

    while (old_mem->GetListLength() < expected) {

      std::this_thread::yield();

    }

  }



  // Wait for all in-progress writes to the old MemTable to complete

  {

    uint64_t expected = old_mem->GetMaxEdgeNum();

    while (old_mem->GetListLength() < expected) {

      std::this_thread::yield();

    }

  }



  // Wait for all in-progress writes to the old MemTable to complete

  // before triggering the save. This prevents the save from iterating

  // vertex_adjs while other threads are still writing to it.

  {

    uint64_t expected = old_mem->GetMaxEdgeNum();

    while (old_mem->GetListLength() < expected) {

      std::this_thread::yield();

    }

  }



  #ifdef DEBUG_COST

  MemTable* mem = memTable_.load(std::memory_order_relaxed);

  std::cout << " ---memTable.edge_num=" << mem->GetListLength() << std::endl;

  #endif



  // switch memtable to im_mem



  {

    // count insert memtable time

    #ifdef DEBUG_COST

    if (put_memtable_time_per < 0) {

      put_memtable_time_per = utils::GetCurrentTime();

    } else {

      double t = utils::GetCurrentTime() - put_memtable_time_per;

      std::cout << "------------insert_time=" << t << std::endl;

      put_memtable_time_per = utils::GetCurrentTime();

      put_memtable_time_sum += t;

    }

    #endif

  }



// /*

  MemTable* null_memtable = get_newmemTable();

  // SetLastSequence(LastSequence() + old_mem->GetMaxEdgeNum());

  null_memtable->SetStartTime(

      automic_get_global_seq(null_memtable->GetMaxEdgeNum()));

  null_memtable->SetLive(true);

  null_memtable->SetFid(__sync_fetch_and_add(&currentTime, 1));

  memTable_.store(null_memtable, std::memory_order_release);



#ifdef DEL_EDGE_SEPARATE

{

  // std::cout << " map.size=" << del_record_manager_.size() << std::endl;

  // [cleaned garbled comment]

  del_record_manager_.clean();

  // std::cout << " map.size=" << del_record_manager_.size() << std::endl;

}

#endif



  memtable_cv_.notify_all();





  l0_versionset_->VersionLock();

  #ifndef VM_RW_LOCK

  std::shared_ptr<VersionAndMemTable>

                  old_vm = std::atomic_load(&sv_.version_memtable);

  #else

  std::shared_ptr<VersionAndMemTable> old_vm;

  {

    std::shared_lock r_lock(sv_.vm_rw_mtx);

    old_vm = sv_.version_memtable;

  }

  #endif

  std::shared_ptr<VersionAndMemTable> new_vm

      = std::make_shared<VersionAndMemTable>();

  new_vm->batch_insert_tb(old_vm->menTables);

  new_vm->batch_insert_large_tb(old_vm->largeMemTables);

  new_vm->set_vs(old_vm->current_);

  new_vm->insert_tb(null_memtable);

  #ifndef VM_RW_LOCK

  std::atomic_store(&sv_.version_memtable, new_vm);

  #else

  {

    std::unique_lock w_lock(sv_.vm_rw_mtx);

    sv_.version_memtable = new_vm;

  }

  #endif

  global_version_id_.fetch_add(1, std::memory_order_acquire);

  l0_versionset_->VersionUnLock();

// */



/*

  mu_.Lock();

  SetLastSequence(LastSequence() + old_mem->GetMaxEdgeNum());

  // switch memtable to im_mem

  MemTable* null_memtable = get_newmemTable();

  null_memtable->SetLive(true);

  memTable_.store(null_memtable, std::memory_order_release);

  memtabl_state_cv_.SignalAll();

  mu_.Unlock();

*/



  bool open_extra_compression_thread = true;

  // debug

  // {

  //   std::cout << " debug: just a thread save sst..." << std::endl;

  //   open_extra_compression_thread = false;

  // }

  if (open_extra_compression_thread) {

    auto save = [this] (MemTable* immemTable) {
      const auto started = std::chrono::steady_clock::now();
      RunBackgroundTask("memtable flush", [&] {
        immemTable->save2eSSTable(dataDir, currentTime, fileMetaCache[0], &maintenance_io_.memtable_l0);
      });
      const auto finished = std::chrono::steady_clock::now();
      const auto elapsed_us = std::chrono::duration_cast<
          std::chrono::microseconds>(finished - started).count();
      background_memtable_flush_count_.fetch_add(
          1, std::memory_order_relaxed);
      background_memtable_flush_time_us_.fetch_add(
          static_cast<uint64_t>(elapsed_us), std::memory_order_relaxed);

      recycle_memTable(immemTable);

      // Enqueue compaction separately to avoid blocking flushes
      pending_bg_compaction_tasks_.fetch_add(1, std::memory_order_release);
      worker_pool.enqueue([this]() {
        RunBackgroundTask("compaction", [this] { compactor_.MaybeScheduleCompaction(); });
        pending_bg_compaction_tasks_.fetch_sub(1, std::memory_order_release);
      });

      pending_bg_tasks_.fetch_sub(1, std::memory_order_release);

    };

    pending_bg_tasks_.fetch_add(1, std::memory_order_release);

    worker_pool.enqueue(save, old_mem);

  } else {

    old_mem->save2eSSTable(dataDir, currentTime, fileMetaCache[0], &maintenance_io_.memtable_l0);

    recycle_memTable(old_mem);

    compactor_.MaybeScheduleCompaction();

  }

}



void LSMStore::put_edge_in_largeMemTable(VertexId_t src, VertexId_t dst,
                        const EdgeProperty_t &s){
  ScopedWriter writer(this);
  check_vertex_id(src);
  check_vertex_id(dst);
  Marker_t marker = false;
  if (s == "~DELETED~") { marker = true; }
  // Batch global sequence numbers thread-locally so the large-vertex write
  // path does not hit the global atomic once per edge (mirrors the memtable's
  // bulk reservation of a whole table's seq range).
  static thread_local SequenceNumber_t seq_batch_next = 0;
  static thread_local SequenceNumber_t seq_batch_end = 0;
  static thread_local uint64_t seq_batch_generation =
      std::numeric_limits<uint64_t>::max();
  constexpr SequenceNumber_t kSeqBatchSize = 256;
  const uint64_t generation =
      sequence_generation_.load(std::memory_order_acquire);
  if (generation != seq_batch_generation ||
      seq_batch_next >= seq_batch_end) {
    seq_batch_next = automic_get_global_seq(kSeqBatchSize);
    seq_batch_end = seq_batch_next + kSeqBatchSize;
    seq_batch_generation = generation;
  }
  SequenceNumber_t seq = seq_batch_next++;
  bucket_manager_.PutEdge(src, dst, s, seq, marker);
}

thread_local std::unordered_map<VertexId_t, uint32_t>*
    LSMStore::tl_pending_counts = nullptr;

void LSMStore::PublishPromotionCounts(
    const std::unordered_map<VertexId_t, uint32_t>& counts) {
  const uint32_t threshold = (uint32_t)FLAGS_large_vertex;
  for (auto& kv : counts) {
    uint16_t old = vertex_state_[kv.first].fetch_add(
        (uint16_t)kv.second, std::memory_order_relaxed);
    if ((old & kLargeVertexFlagBit) != 0) {
      continue;  // already promoted; the count is moot
    }
    uint32_t c = (old & 0x7FFFu) + kv.second;
    if (c >= threshold) {
      std::unique_lock<std::shared_mutex> lk(large_vertex_set_mtx_);
      if ((vertex_state_[kv.first].load(std::memory_order_relaxed)
           & kLargeVertexFlagBit) == 0) {
        vertex_state_[kv.first].fetch_or(kLargeVertexFlagBit,
                                         std::memory_order_relaxed);
        large_vertex_set_.insert(kv.first);
      }
    }
  }
}

void LSMStore::put_edges_batch(const std::vector<BatchEdge>& edges) {
  if (edges.empty()) return;
  ScopedWriter writer(this);
  // Defer per-edge promotion counting into a local map: put_edge still does
  // the routing and the memtable/bucket insert, but skips the per-edge atomic
  // RMW on vertex_state_ while tl_pending_counts is set.
  std::unordered_map<VertexId_t, uint32_t> local_counts;
  tl_pending_counts = &local_counts;
  for (const BatchEdge& e : edges) {
    put_edge(e.src, e.dst, e.prop);
  }
  tl_pending_counts = nullptr;
  if (FLAGS_large_vertex > 0) {
    PublishPromotionCounts(local_counts);
  }
}

Status LSMStore::find_edge(VertexId_t src, VertexId_t dst,

                           std::string* property, SSTableCache* it) {

  #ifdef DEBUG_COST

    std::chrono::steady_clock::time_point query_time_find_indext1 = std::chrono::steady_clock::now();

  #endif

  Status rs = Status::kNotFound;

  int pos = it->get(src, dst);

  #ifdef DEBUG_COST

    std::chrono::steady_clock::time_point query_time_find_indext2 = std::chrono::steady_clock::now();

    std::chrono::duration<double> query_time_find_indextime_span = std::chrono::duration_cast<std::chrono::duration<double>>(query_time_find_indext2 - query_time_find_indext1);

    // query_time_find_index += query_time_find_indextime_span.count();

    write_add(&query_time_find_index, query_time_find_indextime_span.count());

  #endif

  // std::cout << " pos=" << pos << " path=" << (*it).path << std::endl;

  if(pos < 0)

      return rs;



  uint32_t offset = (it->indexes)[pos].offset;

  uint32_t next_offset = (it->indexes)[pos+1].offset;



  // std::cout << "FLAGS_OPEN_SSTDATA_CACHE=" << FLAGS_OPEN_SSTDATA_CACHE << std::endl;



  if (FLAGS_OPEN_SSTDATA_CACHE == true) {

    rs = find_edge_from_sstdata_cache(src, dst, offset, next_offset,

                                      it->header.timeStamp, property);

  } else {

    std::ifstream* file;

    if (file_handle_cache_.find(it->path) != file_handle_cache_.end()) {

      file = file_handle_cache_[it->path];

    } else {

      file = new std::ifstream(it->path, std::ios::binary|std::ios::in);

      file_handle_cache_.emplace(it->path, file);

    }

    if(!file) {

      printf("Lost file: %s", (it->path).c_str());

      exit(-1);

    }



    rs = find_edge_from_file_with_cache(dst, offset, next_offset, file,

                                        it->path, property);

  }

  return rs;

}



Status LSMStore::find_edge(VertexId_t src, VertexId_t dst,

                           SequenceNumber_t& seq, SSTableCache* it) {

  #ifdef DEBUG_COST

    std::chrono::steady_clock::time_point query_time_find_indext1 = std::chrono::steady_clock::now();

  #endif

  Status rs = Status::kNotFound;

  int pos = it->get(src, dst);

  #ifdef DEBUG_COST

    std::chrono::steady_clock::time_point query_time_find_indext2 = std::chrono::steady_clock::now();

    std::chrono::duration<double> query_time_find_indextime_span = std::chrono::duration_cast<std::chrono::duration<double>>(query_time_find_indext2 - query_time_find_indext1);

    // query_time_find_index += query_time_find_indextime_span.count();

    write_add(&query_time_find_index, query_time_find_indextime_span.count());

  #endif

  // std::cout << " pos=" << pos << " path=" << (*it).path << std::endl;

  if(pos < 0)

      return rs;



  uint32_t offset = (it->indexes)[pos].offset;

  uint32_t next_offset = (it->indexes)[pos+1].offset;



  // std::cout << "FLAGS_OPEN_SSTDATA_CACHE=" << FLAGS_OPEN_SSTDATA_CACHE << std::endl;



  if (FLAGS_OPEN_SSTDATA_CACHE == true) {

    rs = find_edge_from_sstdata_cache(src, dst, offset, next_offset,

                                      it->header.timeStamp, seq);

  } else {

    std::ifstream* file;

    if (file_handle_cache_.find(it->path) != file_handle_cache_.end()) {

      file = file_handle_cache_[it->path];

    } else {

      file = new std::ifstream(it->path, std::ios::binary|std::ios::in);

      file_handle_cache_.emplace(it->path, file);

    }

    if(!file) {

      printf("Lost file: %s", (it->path).c_str());

      exit(-1);

    }



    rs = find_edge_from_file_with_cache(dst, offset, next_offset, file,

                                        it->path, seq);

  }

  return rs;

}



Status LSMStore::find_edge_by_levelindex(VertexId_t src, VertexId_t dst,

                                         std::string* property,

                                         SuperVersion& local_sv) {

  #ifdef DEBUG_COST

    std::chrono::steady_clock::time_point query_time_find_indext1 = std::chrono::steady_clock::now();

  #endif

  Status rs = Status::kNotFound;



  uint32_t fileID = 0;

  uint32_t offset = 0;

  uint32_t next_offset = 0;



  MulLevelIndex& findex = local_sv.findex;

  // FileId_t min_level_0_fid = 0;



  // if (FLAGS_support_mulversion== true) {

  //   ReadLock lock(vertex_rwlocks_[src]);

  //   // findex = vid_to_levelIndex_[src];

  //   // findex.print();

  //   // vid_to_mullevelIndex_[src].print();

  //   memcpy(&findex, &vid_to_mullevelIndex_[src], sizeof(MulLevelIndex));

  // }

  // if (FLAGS_support_mulversion== true) {

  //   min_level_0_fid = findex.get_min_level_0_fid(); // fileID < min_level_0_fid

  // }

  for (int levelID = 0; levelID < LEVEL_INDEX_SIZE; levelID++) {

    if (FLAGS_support_mulversion== false) {

      int index_id = src * LEVEL_INDEX_SIZE + levelID;

      LevelIndex& findex = vid_to_levelIndex_[index_id];

      fileID = findex.get_fileID();



      // std::cout << " fileID=" << fileID

      //           << " offset=" << findex.get_offset()

      //           << " next_offset=" << findex.get_next_offset()

      //           << " levelID=" << levelID+1

      //           << " path=" << (dataDir + "/"

      //                      + std::to_string(fileID) + ".sst")

      //           << std::endl;



      if (fileID == INVALID_File_ID) {

        continue;

      }



      offset = findex.get_offset();

      next_offset = findex.get_next_offset();

      assert(next_offset >= offset);


    } else {

      fileID = findex.get_fileID(levelID);



      // std::cout << " fileID=" << fileID

      //           << " offset=" << findex.get_offset(levelID)

      //           << " next_offset=" << findex.get_next_offset(levelID)

      //           << " levelID=" << levelID+1

      //           << " path=" << (dataDir +  "/"


      //                      + std::to_string(fileID) + ".sst")

      //           << std::endl;



      if (fileID == INVALID_File_ID) {

        continue;

      }



      offset = findex.get_offset(levelID);

      next_offset = findex.get_next_offset(levelID);

      assert(next_offset >= offset);

    }



    if (FLAGS_OPEN_SSTDATA_CACHE == true) {

      try {

        rs = find_edge_from_sstdata_cache(src, dst, offset, next_offset, fileID, property);

      } catch (const std::exception& e) {

        // [DIAG] The missing-fid crash: dump exactly what the read path used.
        fprintf(stderr,
                "[DIAG] find_edge_by_levelindex throw: src=%lu dst=%lu "
                "levelID=%d fileID=%u what=%s\n",
                (unsigned long)src, (unsigned long)dst, levelID, fileID,
                e.what());
        fprintf(stderr, "[DIAG] local_sv_.findex:");
        for (int i = 0; i < LEVEL_INDEX_SIZE; i++) {
          fprintf(stderr, " [%d]fid=%u off=%u next=%u",
                  i, findex.get_fileID(i), findex.get_offset(i),
                  findex.get_next_offset(i));
        }
        fprintf(stderr, "\n");
#ifdef MMAP_DIFF_SIZE_LEVEL_INDEX
        {
          int lv = 0;
          char* p = vid_to_mullevelIndex_.get_level_index_ptr_by_vid(src, lv);
          fprintf(stderr, "[DIAG] src=%lu var-level_num=%d\n",
                  (unsigned long)src, lv);
          if (p != nullptr) {
            MulLevelIndexWithDiffSize li(p, lv);
            for (int i = 0; i < lv; i++) {
              fprintf(stderr,
                      "[DIAG]   slot[%d] level_id=%u fid=%u off=%u next=%u\n",
                      i, li.get_level_id(i), li.get_fileID(i),
                      li.get_offset(i), li.get_next_offset(i));
            }
          }
        }
#endif
        fprintf(stderr, "[DIAG] fileMetaCache:");
        for (int l = 0; l < (int)fileMetaCache.size(); l++) {
          for (auto sst : *(fileMetaCache[l])) {
            if (sst->header.timeStamp == fileID) {
              fprintf(stderr, " fileID=%u in level=%d ref=%d",
                      fileID, l, sst->Getref());
            }
          }
        }
        fprintf(stderr, "\n");
        throw;
      }

      if (rs == Status::kOk && property->empty()) {

      }

      // A miss here is normal: the edge lives in a deeper level. The mapped
      // file is the immutable .sst itself, so re-reading the same range with
      // open/read/close cannot find more; it cost ~16 us per level miss on
      // delicious point reads. Kept only as a diagnostic (--point_file_fallback)
      // that reports any edge the mapping missed.
      if (rs == Status::kNotFound && FLAGS_point_file_fallback) {

        // FALLBACK: direct file read when SSTDataCache mmap misses

        std::string fallback_path = dataDir + "/" + std::to_string(fileID) + ".sst";

        int fallback_fd = ::open(fallback_path.c_str(), O_RDONLY);

        if (fallback_fd >= 0) {

          uint32_t edge_body_sz = sizeof(EdgeBody_t);

          uint32_t num = (next_offset - offset) / edge_body_sz;

          if (num > 0) {

            EdgeBody_t* buf = new EdgeBody_t[num];

            ::lseek(fallback_fd, offset, SEEK_SET);

            ::read(fallback_fd, buf, next_offset - offset);

            for (uint32_t ei = 0; ei < num; ei++) {

              if (buf[ei].get_dst() == dst && !buf[ei].get_marker()) {

                // Found! Read property

                if (property) {

                  EdgePropertyOffset_t prop_off = buf[ei].get_prop_pointer();

                  EdgePropertyOffset_t next_prop_off;

                  if (ei + 1 < num) { next_prop_off = buf[ei+1].get_prop_pointer(); } else { EdgeBody_t nb; ::lseek(fallback_fd, offset + (ei+1)*edge_body_sz, SEEK_SET); ::read(fallback_fd, &nb, edge_body_sz); next_prop_off = nb.get_prop_pointer(); }

                  std::string p_path = fallback_path + "_p";

                  int p_fd = ::open(p_path.c_str(), O_RDONLY);

                  if (p_fd >= 0 && next_prop_off > prop_off) {

                    char* pbuf = new char[next_prop_off - prop_off];

                    ::lseek(p_fd, prop_off, SEEK_SET);

                    ::read(p_fd, pbuf, next_prop_off - prop_off);

                    property->assign(pbuf, next_prop_off - prop_off);

                    delete[] pbuf;

                    ::close(p_fd);

                  }

                }

                rs = Status::kOk;

                static std::atomic<uint64_t> fb_cnt{0};

                const uint64_t fc = fb_cnt.fetch_add(1, std::memory_order_relaxed) + 1;

                if (fc <= 20 || fc % 100000 == 0) {
                  fprintf(stderr, "[POINT_FILE_FALLBACK] #%lu recovered src=%lu dst=%lu fid=%u\n",
                          (unsigned long)fc, (unsigned long)src, (unsigned long)dst, fileID);
                }

                break;

              }

            }

            delete[] buf;

          }

          ::close(fallback_fd);

        }

      }

    } else {

      std::string path = dataDir + "/" + std::to_string(fileID) + ".sst";

      std::ifstream* file;

      if (file_handle_cache_.find(path) != file_handle_cache_.end()) {

        file = file_handle_cache_[path];

      } else {

        file = new std::ifstream(path, std::ios::binary|std::ios::in);

        file_handle_cache_.emplace(path, file);

      }

      if(!file) {

        printf("Lost file: %s", path.c_str());

        exit(-1);

      }



      rs = find_edge_from_file_with_cache(dst, offset, next_offset, file, path,

                                          property);

    }

    if (rs != Status::kNotFound) { // not found in the edge list of this file

      break;

    }

  }



  #ifdef DEBUG_COST

    std::chrono::steady_clock::time_point query_time_find_indext2 = std::chrono::steady_clock::now();

    std::chrono::duration<double> query_time_find_indextime_span = std::chrono::duration_cast<std::chrono::duration<double>>(query_time_find_indext2 - query_time_find_indext1);

    // query_time_find_index += query_time_find_indextime_span.count();

    write_add(&query_time_find_index, query_time_find_indextime_span.count());

  #endif



  return rs;

}



Status LSMStore::find_edge_by_levelindex(VertexId_t src, VertexId_t dst,

                                         FileId_t& fid, SequenceNumber_t& seq,

                                         SuperVersion& local_sv) {

  #ifdef DEBUG_COST

    std::chrono::steady_clock::time_point query_time_find_indext1 = std::chrono::steady_clock::now();

  #endif

  Status rs = Status::kNotFound;



  uint32_t fileID = 0;

  uint32_t offset = 0;

  uint32_t next_offset = 0;



  MulLevelIndex& findex = local_sv.findex;

  // FileId_t min_level_0_fid = 0;



  // if (FLAGS_support_mulversion== true) {

  //   ReadLock lock(vertex_rwlocks_[src]);

  //   // findex = vid_to_levelIndex_[src];

  //   // findex.print();

  //   // vid_to_mullevelIndex_[src].print();

  //   memcpy(&findex, &vid_to_mullevelIndex_[src], sizeof(MulLevelIndex));

  // }

  // if (FLAGS_support_mulversion== true) {

  //   min_level_0_fid = findex.get_min_level_0_fid(); // fileID < min_level_0_fid

  // }

  for (int levelID = 0; levelID < LEVEL_INDEX_SIZE; levelID++) {

    if (FLAGS_support_mulversion== false) {

      int index_id = src * LEVEL_INDEX_SIZE + levelID;

      LevelIndex& findex = vid_to_levelIndex_[index_id];

      fileID = findex.get_fileID();



      // std::cout << " fileID=" << fileID+1

      //           << " offset=" << findex.get_offset()

      //           << " next_offset=" << findex.get_next_offset()

      //           << " levelID=" << levelID

      //           << " path=" << (dataDir + "/level-" + std::to_string(levelID) + "/"

      //                      + std::to_string(fileID) + ".sst")

      //           << std::endl;



      if (fileID == INVALID_File_ID) {

        continue;

      }



      offset = findex.get_offset();

      next_offset = findex.get_next_offset();

      assert(next_offset >= offset);

    } else {

      fileID = findex.get_fileID(levelID);



      // std::cout << " fileID=" << fileID+1

      //           << " offset=" << findex.get_offset(levelID)

      //           << " next_offset=" << findex.get_next_offset(levelID)

      //           << " levelID=" << levelID

      //           << " path=" << (dataDir + "/level-" + std::to_string(levelID) + "/"

      //                      + std::to_string(fileID) + ".sst")

      //           << std::endl;



      if (fileID == INVALID_File_ID) {

        continue;

      }



      offset = findex.get_offset(levelID);

      next_offset = findex.get_next_offset(levelID);

      assert(next_offset >= offset);

    }



    fid = fileID;



    if (FLAGS_OPEN_SSTDATA_CACHE == true) {

#ifdef USE_DIRECTEDIO

      rs = find_edge_from_file_with_cache_by_directed_IO(src, dst, offset, 

                                                      next_offset, fileID, seq);

#else

      rs = find_edge_from_sstdata_cache(src, dst, offset, next_offset, fileID, seq);

#endif

      // Same diagnostic-only file fallback as the property overload above.
      if (rs == Status::kNotFound && FLAGS_point_file_fallback) {

        std::string fb_path = dataDir + "/" + std::to_string(fileID) + ".sst";

        int fb_fd = ::open(fb_path.c_str(), O_RDONLY);

        if (fb_fd >= 0) {

          uint32_t eb_sz = sizeof(EdgeBody_t);

          uint32_t n = (next_offset - offset) / eb_sz;

          if (n > 0 && n <= 256) {

            EdgeBody_t* buf = new EdgeBody_t[n];

            ::lseek(fb_fd, offset, SEEK_SET);

            ::read(fb_fd, buf, next_offset - offset);

            for (uint32_t ei = 0; ei < n; ei++) {

              if (buf[ei].get_dst() == dst && !buf[ei].get_marker()) {

                seq = buf[ei].get_seq();

                rs = Status::kOk;

                break;

              }

            }

            delete[] buf;

          }

          ::close(fb_fd);

        }

      }

    } else {

      std::string path = dataDir + "/" + std::to_string(fileID) + ".sst";

      std::ifstream* file;

      if (file_handle_cache_.find(path) != file_handle_cache_.end()) {

        file = file_handle_cache_[path];

      } else {

        file = new std::ifstream(path, std::ios::binary|std::ios::in);

        file_handle_cache_.emplace(path, file);

      }

      if(!file) {

        printf("Lost file: %s", path.c_str());

        exit(-1);

      }



      rs = find_edge_from_file_with_cache(dst, offset, next_offset, file, path,

                                          seq);

    }

    if (rs != Status::kNotFound) { // not found in the edge list of this file

      break;

    }

  }



  #ifdef DEBUG_COST

    std::chrono::steady_clock::time_point query_time_find_indext2 = std::chrono::steady_clock::now();

    std::chrono::duration<double> query_time_find_indextime_span = std::chrono::duration_cast<std::chrono::duration<double>>(query_time_find_indext2 - query_time_find_indext1);

    // query_time_find_index += query_time_find_indextime_span.count();

    write_add(&query_time_find_index, query_time_find_indextime_span.count());

  #endif



  return rs;

}



void LSMStore::get_superversion(SuperVersion& local_sv) {

  // [cleaned garbled comment]

  // l0_versionset_->VersionLock();

  // {

  //   // get memtable

  //   for (auto tb : memTable_list_) {

  //     if (tb->IsLive() == true && tb->IsFlash() == false) {

  //       sv.menTables.push_back(tb);

  //       tb->Ref();

  //     }

  //   }

  //   // get curr_version

  //   sv.current_ = l0_versionset_->GetCurrent();

  //   sv.current_->Ref();

  // }

  // l0_versionset_->VersionUnLock();



  // way2: local

  // {

  // [cleaned garbled comment]

  //     local_sv.version_memtable = std::atomic_load(&sv_.version_memtable);

  //   } else {

  //     local_sv.version_memtable = sv_.version_memtable;

  //   }

  //   return ;

  // }



  // way3: atomic

  #ifndef VM_RW_LOCK

  local_sv.version_memtable = std::atomic_load(&sv_.version_memtable);

  #else

  {

    std::shared_lock r_lock(sv_.vm_rw_mtx);

    local_sv.version_memtable = sv_.version_memtable;

  }

  #endif

}



void LSMStore::RefreshReadView(ThreadReadView& reader) {
  const auto version = global_version_id_.load(std::memory_order_relaxed);
  if (!reader.view.version_memtable || reader.version != version) {
    get_superversion(reader.view);
    reader.version = version;
  }
}

void LSMStore::get_superversion() {
  RefreshReadView(read_views_.local());
}


/**

 * Returns the property of the given edge.

 * An empty string indicates not found.

 */

Status LSMStore::get_edge(VertexId_t src, VertexId_t dst, std::string* property)

{

    bool is_large = FLAGS_large_vertex > 0 && IsLargeVertexFlagSet(src);





    // edge.print();

    // memTable_->print("LSMStore::get_edge");

    // std::cout << "src=" << src << " dst=" << dst << std::endl;



    auto& local_sv_ = read_views_.local().view;



  // [cleaned garbled comment]

    if (FLAGS_support_mulversion== true) {

      // get_superversion();

      get_superversion(local_sv_);

    }



    #ifdef DEBUG_COST

      std::chrono::steady_clock::time_point t1 = std::chrono::steady_clock::now();

    #endif



    Status rs = kNotFound;

    // After ConsolidateLargeVertices(), large vertices are bucket-only: their
    // time-domain (memtable/LSM) copies are stale and skipped.
    const bool consolidated_large =
        is_large && consolidation_done_.load(std::memory_order_acquire);

    const bool memtable_skipped =
        memtable_released_.load(std::memory_order_acquire);

    if (!consolidated_large && FLAGS_support_mulversion == false &&
        !memtable_skipped) {

      // Status rs = memTable_->get(edge, property);

      MemTable* mem = memTable_.load(std::memory_order_acquire);

      Status rs = mem->get(src, dst, property);

      if(rs != Status::kNotFound) {



          g_lv_fastpath_edges.fetch_add(1, std::memory_order_relaxed); return rs;  // [DBG] MemTable hit

      }

    } else if (!consolidated_large && !memtable_skipped) {

      // Status rs = memTable_->get(edge, property);

      bool found = false;

      for (auto tb : local_sv_.version_memtable->menTables) {

        if (found == false) {

          rs = tb->get(src, dst, property);

          if(rs != Status::kNotFound) {

            found = true;

          }

        }

      }

      if (rs != Status::kNotFound) {

        local_sv_.version_memtable = nullptr;

        return rs;

      }

    }



    #ifdef DEBUG_COST

      std::chrono::steady_clock::time_point t2 = std::chrono::steady_clock::now();

      std::chrono::duration<double> time_span = std::chrono::duration_cast<std::chrono::duration<double>>(t2 - t1);

      // query_time_mem += time_span.count();

      write_add(&query_time_mem, time_span.count());

    #endif





  // [cleaned garbled comment]

  if (is_large) {

    if (FLAGS_support_mulversion == true) {

      for (auto large_tb : local_sv_.version_memtable->largeMemTables) {

        rs = large_tb->get(src, dst, property);

        if (rs != Status::kNotFound) {

          local_sv_.version_memtable = nullptr;

          return rs;

        }

      }

    } else {

      LargeMemTable* large_mem = largeMemTable_.load(std::memory_order_acquire);

      if (large_mem != nullptr) {

        rs = large_mem->get(src, dst, property);

        if (rs != Status::kNotFound) {

          g_lv_fastpath_edges.fetch_add(1, std::memory_order_relaxed); return rs;  // [DBG] LargeMemTable hit

        }

      }

    }

  }

    // ===== BucketManager single-bucket binary-search lookup =====
    if (is_large) {
      if (bucket_manager_.GetEdge(src, dst, property)) {
        g_lv_delta_count.fetch_add(1, std::memory_order_relaxed); return Status::kOk;  // [DBG] BucketManager hit
      }
      if (consolidated_large) {
        // Bucket-only: a miss after consolidation means the edge does not
        // exist (the stale LSM copies are skipped on purpose).
        return Status::kNotFound;
      }
    }





    // When cannot find in memTable, try to find in SSTables.

    // level-0

    if (FLAGS_support_mulversion== false) {

      int levelNum = fileMetaCache.size();

      for (auto it = fileMetaCache[0]->begin();

           it != fileMetaCache[0]->end(); ++it) {

        if(src <= ((*it)->header).maxKey && src >= ((*it)->header).minKey) {

          rs = find_edge(src, dst, property, *it);

          if (rs == Status::kNotFound) { // not found in the edge list of this file

            continue;

          } else {

            return rs;

          }

        }

      }

    } else {

      {

        // [TEST] // [TEST] vertex_rwlocks_[src].ReadLock();

#ifdef MMAP_DIFF_SIZE_LEVEL_INDEX

        // Single-snapshot + reader lock: the variable-size mapping
        // (vid -> level_num/array_id) is republished by compaction under the
        // vertex write lock; without the read lock a recycled slot can be
        // dereferenced as this vertex's entry (stale/deleted file id).
        vertex_rwlocks_[src].ReadLock();

        int level_num = 0;

        char* ptr = vid_to_mullevelIndex_.get_level_index_ptr_by_vid(src, level_num);

        if (ptr != nullptr) {

          MulLevelIndexWithDiffSize level_index = MulLevelIndexWithDiffSize(ptr, level_num);

          level_index.copy_to_old_index(local_sv_.findex);

        } else {

          // Reset ALL level slots: local_sv_.findex is a thread-local buffer
          // reused across queries. A src with no level-index entry (edges
          // still in the memtable/L0) must not read the previous query's
          // entries -- those can reference files already consumed/deleted by
          // compaction ("No found sstdatacache").
          local_sv_.findex.init();

          local_sv_.findex.set_level_num(0);

        }

        vertex_rwlocks_[src].ReadUnlock();

#elif defined(MMAP_COLD_HOT_LEVEL_INDEX)

        VertexId_t array_id= 0;

        int old_level_num = 0;

        char* ptr = vid_to_mullevelIndex_.

            get_level_index_ptr_by_vid(src, old_level_num, array_id);

        if (ptr != nullptr) {

          MulLevelIndexWithDiffSize level_index 

              = MulLevelIndexWithDiffSize(ptr, old_level_num);

          level_index.copy_to_old_index(local_sv_.findex);

        } else {

          // Reset ALL level slots (same reason as the DIFF_SIZE branch above).
          local_sv_.findex.init();

          local_sv_.findex.set_min_level_0_fid(0);

          local_sv_.findex.set_level_num(0);

        }

#else

        memcpy(&local_sv_.findex, &vid_to_mullevelIndex_[src], sizeof(MulLevelIndex));

      if (src == 782302) {



      }

#endif

        // [TEST] vertex_rwlocks_[src].ReadUnlock();

      }

  // [cleaned garbled comment]

      FileId_t min_level_0_fid = local_sv_.findex.get_min_level_0_fid();

      bool found = false;

      for (auto it : *(local_sv_.version_memtable->current_->GetLevel0Files())) {

        if (it->header.timeStamp >= min_level_0_fid

            && src <= it->header.maxKey && src >= it->header.minKey) {

          rs = find_edge(src, dst, property, it);

          if (rs == Status::kNotFound) { // not found in the edge list of this file

            continue;

          } else {

            // sv.current_->Unref();

            local_sv_.version_memtable = nullptr;

            return rs;

          }

        }

      }

    }



    // level>=1

    std::shared_ptr<VersionAndMemTable> diag_vm = local_sv_.version_memtable; // save for MISS diagnostic

    local_sv_.version_memtable = nullptr;

    rs = find_edge_by_levelindex(src, dst, property, local_sv_);




    if (rs == Status::kNotFound) {

      // Diagnostic: check mutable memTable directly (bypasses version snapshot)

      Status rs2 = Status::kNotFound;

      if (!memtable_released_.load(std::memory_order_acquire)) {
        MemTable* mem = memTable_.load(std::memory_order_acquire);
        rs2 = mem->get(src, dst, property);
      }

      if (rs2 != Status::kNotFound) {

        static std::atomic<uint64_t> version_miss{0};

        uint64_t vcount = version_miss.fetch_add(1, std::memory_order_relaxed);

        if (vcount < 5) {


        }

        local_sv_.version_memtable = nullptr;

        return rs2;

      }

      static std::atomic<uint64_t> miss_count{0};

      uint64_t count = miss_count.fetch_add(1, std::memory_order_relaxed);

      if (count < 20) {



      

        // Brute-force: scan ALL SST files in ALL levels to locate the edge

        if (count < 3) {

          bool found_anywhere = false;

          for (size_t lv = 0; lv < fileMetaCache.size(); lv++) {

            for (auto sst : *(fileMetaCache[lv])) {

              SequenceNumber_t probe_seq; Status probe = find_edge(src, dst, probe_seq, sst);

              if (probe != Status::kNotFound) {


#ifdef MMAP_DIFF_SIZE_LEVEL_INDEX

                // Variable-size level index: nothing to materialize here, the
                // reference was only used as a presence probe.

                found_anywhere = true;

#else

                MulLevelIndex& fidx = vid_to_mullevelIndex_[src];


                found_anywhere = true;

#endif

              }

            }

          }

          if (!found_anywhere) {


            // RAW FILE READ: directly inspect what is at the level-index offset

#ifdef MMAP_DIFF_SIZE_LEVEL_INDEX

            MulLevelIndex raw_fidx; raw_fidx.init();

            {

              int lv = 0;

              char* ptr = vid_to_mullevelIndex_.get_level_index_ptr_by_vid(src, lv);

              if (ptr != nullptr) {

                MulLevelIndexWithDiffSize li(ptr, lv);

                li.copy_to_old_index(raw_fidx);

              }

            }

#else

            MulLevelIndex& raw_fidx = vid_to_mullevelIndex_[src];

#endif

            for (int raw_lv = 0; raw_lv < LEVEL_INDEX_SIZE; raw_lv++) {

              FileId_t raw_fid = raw_fidx.get_fileID(raw_lv);

              if (raw_fid == INVALID_File_ID) continue;

              uint32_t raw_off = raw_fidx.get_offset(raw_lv);

              uint32_t raw_noff = raw_fidx.get_next_offset(raw_lv);

              std::string raw_fpath = dataDir + "/" + std::to_string(raw_fid) + ".sst";

              int raw_fd = ::open(raw_fpath.c_str(), O_RDONLY);

              if (raw_fd < 0) {


                continue;

              }

              uint32_t edge_body_size = sizeof(EdgeBody_t);

              uint32_t range = raw_noff - raw_off;

              uint32_t num_edges = range / edge_body_size;


              if (num_edges > 0) {

                EdgeBody_t* raw_buf = new EdgeBody_t[num_edges];

                ::lseek(raw_fd, raw_off, SEEK_SET);

                ::read(raw_fd, raw_buf, range);

                for (uint32_t ei = 0; ei < num_edges; ei++) {


                  if (raw_buf[ei].get_dst() == dst) {


                  }

                }

                delete[] raw_buf;

              }

              ::close(raw_fd);

            }

          }

        }}

    }

    local_sv_.version_memtable = nullptr;

    if (rs != Status::kOk) {
      static std::atomic<uint64_t> dbg_miss{0};
      uint64_t mn = dbg_miss.fetch_add(1) + 1;
      if (mn <= 20 || mn % 100000 == 0) {
        fprintf(stderr, "[GET_EDGE-MISS] #%lu src=%lu dst=%lu status=%d\n",
                (unsigned long)mn, (unsigned long)src, (unsigned long)dst, (int)rs);
      }
    }
    return rs;
}

/**

 * Returns the fid and seq(eid) of the given edge.

 */

Status LSMStore::get_edge(VertexId_t src, VertexId_t dst,

                          FileId_t& fid, SequenceNumber_t& seq) {

    bool is_large = FLAGS_large_vertex > 0 && IsLargeVertexFlagSet(src);

    // edge.print();

    // memTable_->print("LSMStore::get_edge");

    // std::cout << "src=" << src << " dst=" << dst << std::endl;



    auto& local_sv_ = read_views_.local().view;



  // [cleaned garbled comment]

    if (FLAGS_support_mulversion== true) {

      // get_superversion();

      get_superversion(local_sv_);

    }



    #ifdef DEBUG_COST

      std::chrono::steady_clock::time_point t1 = std::chrono::steady_clock::now();

    #endif



    Status rs = kNotFound;



    if (FLAGS_support_mulversion == false &&
        !memtable_released_.load(std::memory_order_acquire)) {

      // Status rs = memTable_->get(edge, property);

      MemTable* mem = memTable_.load(std::memory_order_acquire);

      Status rs = mem->get(src, dst, fid, seq);

      if(rs != Status::kNotFound) {

          return rs;

      }

    } else {

      // Status rs = memTable_->get(edge, property);

      bool found = false;

      for (auto tb : local_sv_.version_memtable->menTables) {

        if (found == false) {

          rs = tb->get(src, dst, fid, seq);

          if(rs != Status::kNotFound) {

            found = true;

          }

        }

      }

      if (rs != Status::kNotFound) {

        local_sv_.version_memtable = nullptr;

        return rs;

      }

    }



    #ifdef DEBUG_COST

      std::chrono::steady_clock::time_point t2 = std::chrono::steady_clock::now();

      std::chrono::duration<double> time_span = std::chrono::duration_cast<std::chrono::duration<double>>(t2 - t1);

      // query_time_mem += time_span.count();

      write_add(&query_time_mem, time_span.count());

    #endif





  // [cleaned garbled comment]

    if (is_large) {

      if (FLAGS_support_mulversion == true) {

        for (auto large_tb : local_sv_.version_memtable->largeMemTables) {

          rs = large_tb->get(src, dst, fid, seq);

          if (rs != Status::kNotFound) {

            local_sv_.version_memtable = nullptr;

            return rs;

          }

        }

      } else {

        LargeMemTable* large_mem = largeMemTable_.load(std::memory_order_acquire);

        if (large_mem != nullptr) {

          rs = large_mem->get(src, dst, fid, seq);

          if (rs != Status::kNotFound) {

            return rs;

          }

        }

      }

    }



  // [cleaned garbled comment]



    // std::cout << " \n----To find in files.\n";




    // ===== ��ȵ����·����ͨ��ר������ֱ�Ӷ�λ SST �ļ� =====
    if (false) { // [TODO: BucketManager single-edge lookup]
      g_lv_index_hit.fetch_add(1, std::memory_order_relaxed);
      // [REMOVED] auto sst_list = large_vertex_sst_index_.GetAllReverse(src);
      // [REMOVED] for (SSTableCache* sst : sst_list) {
      //   Status rs = find_edge(src, dst, seq, sst);
      //   if (rs != Status::kNotFound) { return rs; }
    }  // end if(false) dead code block



    // When cannot find in memTable, try to find in SSTables.

    // level-0

    if (FLAGS_support_mulversion== false) {

      int levelNum = fileMetaCache.size();

      for (auto it = fileMetaCache[0]->begin();

           it != fileMetaCache[0]->end(); ++it) {

        if(src <= ((*it)->header).maxKey && src >= ((*it)->header).minKey) {

          fid = ((*it)->header).timeStamp;

          rs = find_edge(src, dst, seq, *it);

          if (rs == Status::kNotFound) { // not found in the edge list of this file

            continue;

          } else {

            return rs;

          }

        }

      }

    } else {

      {

        // [TEST] // [TEST] vertex_rwlocks_[src].ReadLock();

#ifdef MMAP_DIFF_SIZE_LEVEL_INDEX

        // Single-snapshot + reader lock: the variable-size mapping
        // (vid -> level_num/array_id) is republished by compaction under the
        // vertex write lock; without the read lock a recycled slot can be
        // dereferenced as this vertex's entry (stale/deleted file id).
        vertex_rwlocks_[src].ReadLock();

        int level_num = 0;

        char* ptr = vid_to_mullevelIndex_.get_level_index_ptr_by_vid(src, level_num);

        if (ptr != nullptr) {

          MulLevelIndexWithDiffSize level_index = MulLevelIndexWithDiffSize(ptr, level_num);

          level_index.copy_to_old_index(local_sv_.findex);

        } else {

          // Reset ALL level slots: local_sv_.findex is a thread-local buffer
          // reused across queries. A src with no level-index entry (edges
          // still in the memtable/L0) must not read the previous query's
          // entries -- those can reference files already consumed/deleted by
          // compaction ("No found sstdatacache").
          local_sv_.findex.init();

          local_sv_.findex.set_level_num(0);

        }

        vertex_rwlocks_[src].ReadUnlock();

#elif defined(MMAP_COLD_HOT_LEVEL_INDEX)

        VertexId_t array_id= 0;

        int old_level_num = 0;

        char* ptr = vid_to_mullevelIndex_.

            get_level_index_ptr_by_vid(src, old_level_num, array_id);

        if (ptr != nullptr) {

          MulLevelIndexWithDiffSize level_index 

              = MulLevelIndexWithDiffSize(ptr, old_level_num);

          level_index.copy_to_old_index(local_sv_.findex);

        } else {

          // Reset ALL level slots (same reason as the DIFF_SIZE branch above).
          local_sv_.findex.init();

          local_sv_.findex.set_min_level_0_fid(0);

          local_sv_.findex.set_level_num(0);

        }

#else

  // [cleaned garbled comment]

        memcpy(&local_sv_.findex, &vid_to_mullevelIndex_[src], sizeof(MulLevelIndex));

#endif

        // [TEST] vertex_rwlocks_[src].ReadUnlock();

      }

  // [cleaned garbled comment]

      FileId_t min_level_0_fid = local_sv_.findex.get_min_level_0_fid();

      bool found = false;

      for (auto it : *(local_sv_.version_memtable->current_->GetLevel0Files())) {

        if (it->header.timeStamp >= min_level_0_fid

            && src <= it->header.maxKey && src >= it->header.minKey) {

          fid = it->header.timeStamp;

          rs = find_edge(src, dst, seq, it);

          if (rs == Status::kNotFound) { // not found in the edge list of this file

            continue;

          } else {

            // sv.current_->Unref();

            local_sv_.version_memtable = nullptr;

            return rs;

          }

        }

      }

    }



    // level>=1

    local_sv_.version_memtable = nullptr;

    rs = find_edge_by_levelindex(src, dst, fid, seq, local_sv_);

    return rs;

}



/// Binary search for the target destination vertex in the body part of the edge file.

bool LSMStore::find(VertexId_t target, uint32_t s_offset, uint32_t e_offset,

          uint32_t step_offset, std::ifstream& file,

          uint32_t& obj_offset) {

  if(s_offset >= e_offset)

      return false;

  obj_offset = e_offset;

  uint32_t mid_offset;

  VertexId_t temp_k;

  while (s_offset < e_offset){

      mid_offset = s_offset

                   + (e_offset - s_offset)/2

                      /step_offset*step_offset; // Guaranteed to round down

      file.seekg(mid_offset);

      file.read((char*)(&temp_k), sizeof(VertexId_t));

      if (temp_k == target) {

          e_offset = mid_offset;

      } else if (temp_k < target) {

          s_offset = mid_offset + step_offset;

      } else if (temp_k > target) {

          e_offset = mid_offset;

      }

  }

  // bound is left closed right open: [)

  if (s_offset >= obj_offset) return false;

  VertexId_t dis_ = 0;

  file.seekg(s_offset);

  file.read((char*)(&dis_), sizeof(VertexId_t));

  if (dis_ != target) return false;

  obj_offset = s_offset;

  return true;

}



Status LSMStore::find_edge_from_sstdata_cache(VertexId_t src, VertexId_t dst,

                                    uint32_t s_offset, uint32_t e_offset,

                                    uint32_t fileID, SequenceNumber_t& seq) {

  #ifdef DEBUG_COST

    std::chrono::steady_clock::time_point query_time_find_edget1 = std::chrono::steady_clock::now();

  #endif

  Status result = Status::kNotFound;

  SSTDataCache* sstcache = sstdata_manager_.get_data(fileID);



  //-------------------------------------------

//-------------------------------------------



  uint32_t edge_body_size = sizeof(EdgeBody_t);

  uint32_t adj_size = (e_offset - s_offset) / edge_body_size;

  const auto views = sstcache->PointReadMappings(FLAGS_point_random_mmap);
  char *body_buffer = views.bodies;



  int low = s_offset;

  int high = e_offset;

  assert(low >= 0);

  assert(high >= 0);



  // print_ssTable(path);



  if (adj_size < BINARY_THRESHOLD_FIND_EDGE) {

    for ( ; low < high; low+=edge_body_size) {

      EdgeBody_t* body = reinterpret_cast<EdgeBody_t *>(body_buffer+low);

      if (body->get_dst() == dst) {

        if(!body->get_marker()) {

          seq = body->get_seq();

          result = Status::kOk;

        } else {

          result = Status::kDelete;

        }

        break;

      }

    }

  } else {

    int mid = 0;

    while (low < high) {

        // mid = (low + high) >> 1;

        mid = low + (high - low) / 2 / edge_body_size * edge_body_size;

        if ( reinterpret_cast<EdgeBody_t *>(body_buffer+mid)->get_dst() >= dst)

            high = mid;

        else {

            low = mid + edge_body_size;

        }

    }

    if (low < e_offset) {

      EdgeBody_t* body = reinterpret_cast<EdgeBody_t *>(body_buffer+low);

      if (body->get_dst() == dst) {

        if(!body->get_marker()) {

          seq = body->get_seq();

          result = Status::kOk;

        } else {

          result = Status::kDelete;

        }

      }

    }

  }



  #ifdef DEBUG_COST

    std::chrono::steady_clock::time_point query_time_find_edget2 = std::chrono::steady_clock::now();

    std::chrono::duration<double> query_time_find_edgetime_span

        = std::chrono::duration_cast<std::chrono::duration<double>>(query_time_find_edget2 - query_time_find_edget1);

    // query_time_find_edge += query_time_find_edgetime_span.count();

    write_add(&query_time_find_edge, query_time_find_edgetime_span.count());

  #endif



  return result;

}



Status LSMStore::find_edge_from_sstdata_cache(VertexId_t src, VertexId_t dst,

                                    uint32_t s_offset, uint32_t e_offset,

                                    uint32_t fileID, std::string* property) {

  #ifdef DEBUG_COST

    std::chrono::steady_clock::time_point query_time_find_edget1 = std::chrono::steady_clock::now();

  #endif



  Status result = Status::kNotFound;

  SSTDataCache* sstcache = sstdata_manager_.get_data(fileID);



  //-------------------------------------------

//-------------------------------------------



  uint32_t edge_body_size = sizeof(EdgeBody_t);

  uint32_t adj_size = (e_offset - s_offset) / edge_body_size;

  const auto views = sstcache->PointReadMappings(FLAGS_point_random_mmap);
  char *body_buffer = views.bodies;



  int low = s_offset;

  int high = e_offset;

  assert(low >= 0);

  assert(high >= 0);



  // print_ssTable(path);



  if (adj_size < BINARY_THRESHOLD_FIND_EDGE) {

    for ( ; low < high; low+=edge_body_size) {

      EdgeBody_t* body = reinterpret_cast<EdgeBody_t *>(body_buffer+low);

      if (body->get_dst() == dst) {

        if(!body->get_marker()) {

          result = Status::kOk;

        } else {

          result = Status::kDelete;

        }

        break;

      }

    }

  } else {

    int mid = 0;

    while (low < high) {

        // mid = (low + high) >> 1;

        mid = low + (high - low) / 2 / edge_body_size * edge_body_size;

        if ( reinterpret_cast<EdgeBody_t *>(body_buffer+mid)->get_dst() >= dst)

            high = mid;

        else {

            low = mid + edge_body_size;

        }

    }

    if (low < e_offset) {

      EdgeBody_t* body = reinterpret_cast<EdgeBody_t *>(body_buffer+low);

      if (body->get_dst() == dst) {

        if(!body->get_marker()) {

          result = Status::kOk;

        } else {

          result = Status::kDelete;

        }

      }

    }

  }



  #ifdef DEBUG_COST

    std::chrono::steady_clock::time_point query_time_find_edget2 = std::chrono::steady_clock::now();

    std::chrono::duration<double> query_time_find_edgetime_span

        = std::chrono::duration_cast<std::chrono::duration<double>>(query_time_find_edget2 - query_time_find_edget1);

    // query_time_find_edge += query_time_find_edgetime_span.count();

    write_add(&query_time_find_edge, query_time_find_edgetime_span.count());

  #endif



  #ifdef DEBUG_COST

    std::chrono::steady_clock::time_point query_time_find_propertyt1 = std::chrono::steady_clock::now();

  #endif





  // load property

  if (result == Status::kOk) {

    char *property_buffer = views.properties;



    EdgePropertyOffset_t property_offset =

        reinterpret_cast<EdgeBody_t *>(body_buffer+low)->get_prop_pointer();

    uint32_t length =

      reinterpret_cast<EdgeBody_t *>(

          body_buffer + low + edge_body_size)->get_prop_pointer()

          - property_offset;

    assert(length < 1024);

    if (length > 0) {

      property->assign(property_buffer+property_offset, length);

    } else {

      property->clear();

    }

  }



  // std::cout << "-----cache...property=" << (*property) << std::endl;



  #ifdef DEBUG_COST

    std::chrono::steady_clock::time_point query_time_find_propertyt2 = std::chrono::steady_clock::now();

    std::chrono::duration<double> query_time_find_propertytime_span

        = std::chrono::duration_cast<std::chrono::duration<double>>(query_time_find_propertyt2 - query_time_find_propertyt1);

    // query_time_find_property += query_time_find_propertytime_span.count();

    write_add(&query_time_find_property, query_time_find_propertytime_span.count());

  #endif



  return result;

}



Status LSMStore::find_edges_from_sstdata_cache(uint32_t s_offset,

                                               uint32_t e_offset,

                                               uint32_t fileID,

                                               std::vector<Edge>& edges, SSTReadPattern pattern) {

  #ifdef DEBUG_COST

    std::chrono::steady_clock::time_point query_time_find_edget1 = std::chrono::steady_clock::now();

  #endif



  Status result = Status::kNotFound;

  SSTDataCache* sstcache = sstdata_manager_.get_data(fileID);

  assert(sstcache != nullptr);

  uint32_t edge_body_size = sizeof(EdgeBody_t);



  uint32_t adj_size = (e_offset - s_offset) / edge_body_size;

  const auto view = sstcache->AdjacencyReadMappings(pattern);
  char *body_buffer = view.bodies;



  uint32_t low = s_offset;

  uint32_t high = e_offset;



  // print_ssTable(path);



  // e1, e2, e3, e4,

  VertexId_t saved_key = INVALID_VERTEX_ID;

  bool skipping = false;

  char* property_buffer = view.properties;
  const size_t property_size = sstcache->GetPropertySize();

  edges.reserve(edges.size() + adj_size);

  for ( ; low < high; low+=edge_body_size) {

    EdgeBody_t* body = reinterpret_cast<EdgeBody_t *>(body_buffer+low);

    // body->print();

    if (!(skipping && body->get_dst() == saved_key)) {

      if (body->get_marker() == 0) {

        const EdgePropertyOffset_t property_offset =
            body->get_prop_pointer();
        const EdgePropertyOffset_t next_property_offset =
            reinterpret_cast<EdgeBody_t*>(body_buffer + low + edge_body_size)
                ->get_prop_pointer();
        if (next_property_offset < property_offset ||
            next_property_offset > property_size) {
          throw std::runtime_error(
              "invalid SST property offsets for fid=" +
              std::to_string(fileID));
        }
        const size_t property_length =
            static_cast<size_t>(next_property_offset - property_offset);
        EdgeProperty_t property;
        if (property_length != 0) {
          property.assign(property_buffer + property_offset, property_length);
        }
        edges.emplace_back(body->get_dst(), body->get_seq(), false,
                           std::move(property));
        result = Status::kOk;

      } else {

        saved_key = body->get_dst();

        skipping = true;

      }

    }

    // std::cout << " got." << std::endl;

  }



  #ifdef DEBUG_COST

    std::chrono::steady_clock::time_point query_time_find_edget2 = std::chrono::steady_clock::now();

    std::chrono::duration<double> query_time_find_edgetime_span

        = std::chrono::duration_cast<std::chrono::duration<double>>(query_time_find_edget2 - query_time_find_edget1);

    // query_time_find_edge += query_time_find_edgetime_span.count();

    write_add(&query_time_find_edge, query_time_find_edgetime_span.count());

  #endif



  // load property

  // if (result == Status::kOk) {

  //   char *property_buffer = sstcache->GetPropertyData();



  //   EdgePropertyOffset_t property_offset = reinterpret_cast<EdgeBody_t *>(body_buffer+low)->prop_pointer_;

  //   uint32_t length = reinterpret_cast<EdgeBody_t *>(body_buffer+low+edge_body_size)->prop_pointer_ - property_offset;

  //   assert(length < 1024);

  //   if (length > 0) {

  //     property->assign(property_buffer+property_offset, length);

  //   }

  // }



  return result;

}



/// Binary search for the target destination vertex in the body part of the edge file.

/// Note: lower_bound

/// Range: [s_offset, e_offset)

  // [cleaned garbled comment]

Status LSMStore::find_edge_from_file_with_cache(VertexId_t target,

                                                uint32_t s_offset,

                                                uint32_t e_offset,

                                                std::ifstream* file,

                                                std::string& path,

                                                std::string* property) {

  // std::cout << "\ntarget=" << target << std::endl;

  #ifdef DEBUG_COST

    std::chrono::steady_clock::time_point query_time_find_edget1 = std::chrono::steady_clock::now();

  #endif



  if(s_offset >= e_offset)

      return Status::kNotFound;

  uint32_t edge_body_size = sizeof(EdgeBody_t);



  // load whole adjlist of the target node

  uint32_t adj_size = (e_offset - s_offset) / edge_body_size;

  EdgeBody_t *body_buffer = new EdgeBody_t[adj_size + 1];

  auto need_bytes = (adj_size + 1) * edge_body_size;

  file->seekg(s_offset);

  auto read_bytes = file->readsome((char*)body_buffer, need_bytes);  // cache all adj edges of the target node

  assert(need_bytes == read_bytes);



  Status result = Status::kNotFound;

  int low = 0;



  if (adj_size < BINARY_THRESHOLD_FIND_EDGE) {

    for (low = 0; low < adj_size; low++) {

      if (body_buffer[low].get_dst() == target) {

        if(!body_buffer[low].get_marker()) {

          result = Status::kOk;

        } else {

          result = Status::kDelete;

        }

        break;

      }

    }

  } else {

    int high = adj_size;

    int mid = 0;

    while (low < high) {

        mid = (low + high )/2;

        if ( body_buffer[mid].get_dst() >= target)

            high = mid;

        else {

            low = mid + 1;

        }

    }

    if (low < adj_size && body_buffer[low].get_dst() == target) {

      if(!body_buffer[low].get_marker()) {

        result = Status::kOk;

      } else {

        result = Status::kDelete;

      }

    }

  }



  #ifdef DEBUG_COST

    std::chrono::steady_clock::time_point query_time_find_edget2 = std::chrono::steady_clock::now();

    std::chrono::duration<double> query_time_find_edgetime_span = std::chrono::duration_cast<std::chrono::duration<double>>(query_time_find_edget2 - query_time_find_edget1);

    // query_time_find_edge += query_time_find_edgetime_span.count();

    write_add(&query_time_find_edge, query_time_find_edgetime_span.count());

  #endif



  #ifdef DEBUG_COST

    std::chrono::steady_clock::time_point query_time_find_propertyt1 = std::chrono::steady_clock::now();

  #endif



  // load property

  if (result == Status::kOk) {

    std::ifstream* p_file;

    std::string p_path = path +  + "_p";

    if (file_handle_cache_.find(p_path) != file_handle_cache_.end()) {

      p_file = file_handle_cache_[p_path];

    } else {

      p_file = new std::ifstream(p_path, std::ios::binary|std::ios::in);

      file_handle_cache_.emplace(p_path, p_file);

    }



    EdgePropertyOffset_t property_offset = body_buffer[low].get_prop_pointer();

    uint32_t length = body_buffer[low+1].get_prop_pointer() - property_offset;

    assert(length < 1024);

    if (length > 0) {

      property->resize(length);

      p_file->seekg(property_offset);

      p_file->read(&(*property)[0], length);

    } else {

      property->clear();

    }

  }



  // std::cout << " low=" << low << " property=" << (*property) << " result=" << result << std::endl;



  #ifdef DEBUG_COST

    std::chrono::steady_clock::time_point query_time_find_propertyt2 = std::chrono::steady_clock::now();

    std::chrono::duration<double> query_time_find_propertytime_span = std::chrono::duration_cast<std::chrono::duration<double>>(query_time_find_propertyt2 - query_time_find_propertyt1);

    // query_time_find_property += query_time_find_propertytime_span.count();

    write_add(&query_time_find_property, query_time_find_propertytime_span.count());

  #endif



  delete[] body_buffer;

  return result;

}



Status LSMStore::find_edge_from_file_with_cache(VertexId_t target,

                                                uint32_t s_offset,

                                                uint32_t e_offset,

                                                std::ifstream* file,

                                                std::string& path,

                                                SequenceNumber_t& seq) {

  // std::cout << "\ntarget=" << target << std::endl;

  #ifdef DEBUG_COST

    std::chrono::steady_clock::time_point query_time_find_edget1 = std::chrono::steady_clock::now();

  #endif



  if(s_offset >= e_offset)

      return Status::kNotFound;

  uint32_t edge_body_size = sizeof(EdgeBody_t);



  // load whole adjlist of the target node

  uint32_t adj_size = (e_offset - s_offset) / edge_body_size;

  EdgeBody_t *body_buffer = new EdgeBody_t[adj_size + 1];

  auto need_bytes = (adj_size + 1) * edge_body_size;

  file->seekg(s_offset);

  auto read_bytes = file->readsome((char*)body_buffer, need_bytes);  // cache all adj edges of the target node

  assert(need_bytes == read_bytes);



  Status result = Status::kNotFound;

  int low = 0;



  if (adj_size < BINARY_THRESHOLD_FIND_EDGE) {

    for (low = 0; low < adj_size; low++) {

      if (body_buffer[low].get_dst() == target) {

        if(!body_buffer[low].get_marker()) {

          seq = body_buffer[low].get_seq();

          result = Status::kOk;

        } else {

          result = Status::kDelete;

        }

        break;

      }

    }

  } else {

    int high = adj_size;

    int mid = 0;

    while (low < high) {

        mid = (low + high )/2;

        if ( body_buffer[mid].get_dst() >= target)

            high = mid;

        else {

            low = mid + 1;

        }

    }

    if (low < adj_size && body_buffer[low].get_dst() == target) {

      if(!body_buffer[low].get_marker()) {

        seq = body_buffer[low].get_seq();

        result = Status::kOk;

      } else {

        result = Status::kDelete;

      }

    }

  }



  #ifdef DEBUG_COST

    std::chrono::steady_clock::time_point query_time_find_edget2 = std::chrono::steady_clock::now();

    std::chrono::duration<double> query_time_find_edgetime_span = std::chrono::duration_cast<std::chrono::duration<double>>(query_time_find_edget2 - query_time_find_edget1);

    // query_time_find_edge += query_time_find_edgetime_span.count();

    write_add(&query_time_find_edge, query_time_find_edgetime_span.count());

  #endif



  delete[] body_buffer;

  return result;

}



Status LSMStore::find_edge_from_file_with_cache_by_directed_IO(

                                    VertexId_t src, VertexId_t dst,

                                    uint32_t s_offset, uint32_t e_offset,

                                    uint32_t fileID, SequenceNumber_t& seq) {

  #ifdef DEBUG_COST

    std::chrono::steady_clock::time_point query_time_find_edget1 = std::chrono::steady_clock::now();

  #endif

  if(s_offset >= e_offset)

      return Status::kNotFound;

  Status result = Status::kNotFound;

  SSTDataCache* sstcache = sstdata_manager_.get_data(fileID);



  //-------------------------------------------

//-------------------------------------------



  if (sstcache == nullptr) {
    throw std::runtime_error("read file not exit: fileID=" + std::to_string(fileID)
      + " offset=" + std::to_string(s_offset) + " " + std::to_string(e_offset));
  }

  uint32_t edge_body_size = sizeof(EdgeBody_t);
  // load whole adjlist of the target node, plus the next body (it bounds the
  // last edge's property), from the edge file mapping
  uint32_t adj_size = (e_offset - s_offset) / edge_body_size;
  auto need_bytes = static_cast<size_t>(adj_size + 1) * edge_body_size;
  EdgeBody_t *body_buffer = new EdgeBody_t[adj_size + 1];
  if (!sstcache->CopyEdgeBytes(body_buffer, s_offset, need_bytes)) {
    delete[] body_buffer;
    throw std::runtime_error("read data size error: fileID=" + std::to_string(fileID)
      + " offset=" + std::to_string(s_offset)
      + " need_bytes=" + std::to_string(need_bytes)
      + " mapped_bytes=" + std::to_string(sstcache->GetEdgeMappingSize()));
  }



  // [cleaned garbled comment]

  // auto read_bytes = file->readsome((char*)body_buffer, need_bytes);  // cache all adj edges of the target node

  // assert(need_bytes == read_bytes);



  int low = 0;



  if (adj_size < BINARY_THRESHOLD_FIND_EDGE) {

    for (low = 0; low < adj_size; low++) {

      if (body_buffer[low].get_dst() == dst) {

        if(!body_buffer[low].get_marker()) {

          seq = body_buffer[low].get_seq();

          result = Status::kOk;

        } else {

          result = Status::kDelete;

        }

        break;

      }

    }

  } else {

    int high = adj_size;

    int mid = 0;

    while (low < high) {

        mid = (low + high )/2;

        if ( body_buffer[mid].get_dst() >= dst)

            high = mid;

        else {

            low = mid + 1;

        }

    }

    if (low < adj_size && body_buffer[low].get_dst() == dst) {

      if(!body_buffer[low].get_marker()) {

        seq = body_buffer[low].get_seq();

        result = Status::kOk;

      } else {

        result = Status::kDelete;

      }

    }

  }



  #ifdef DEBUG_COST

    std::chrono::steady_clock::time_point query_time_find_edget2 = std::chrono::steady_clock::now();

    std::chrono::duration<double> query_time_find_edgetime_span = std::chrono::duration_cast<std::chrono::duration<double>>(query_time_find_edget2 - query_time_find_edget1);

    // query_time_find_edge += query_time_find_edgetime_span.count();

    write_add(&query_time_find_edge, query_time_find_edgetime_span.count());

  #endif



  delete[] body_buffer;

  return result;

}



/// Binary search for the target destination vertex in the body part of the edge file.

/// Note: lower_bound

/// Range: [s_offset, e_offset)

  // [cleaned garbled comment]

Status LSMStore::find_edges_from_file_with_cache(uint32_t s_offset,

                                                 uint32_t e_offset,

                                                 std::ifstream* file,

                                                 SSTableCache* sst,

                                                 std::vector<Edge>& edges) {

  // std::cout << "\n in find_edges_from_file_with_cache:" << std::endl;



  if(s_offset >= e_offset)

      return Status::kNotFound;

  uint32_t edge_body_size = sizeof(EdgeBody_t);

  uint32_t adj_size = (e_offset - s_offset) / edge_body_size;
  // One extra body is the next adjacency's first edge or the file sentinel;
  // its property offset terminates the final property in this adjacency.
  std::vector<EdgeBody_t> body_buffer(adj_size + 1);
  const size_t need_bytes = (adj_size + 1) * edge_body_size;
  file->clear();
  file->seekg(s_offset);
  file->read(reinterpret_cast<char*>(body_buffer.data()), need_bytes);
  if (static_cast<size_t>(file->gcount()) != need_bytes) {
    throw std::runtime_error("short read while loading SST adjacency list");
  }

  std::ifstream property_file(sst->path + "_p",
                              std::ios::binary | std::ios::in);
  if (!property_file) {
    throw std::runtime_error("cannot open SST property file: " +
                             sst->path + "_p");
  }
  property_file.seekg(0, std::ios::end);
  const std::streamoff property_size = property_file.tellg();

  VertexId_t saved_key = INVALID_VERTEX_ID;
  bool skipping = false;
  edges.reserve(edges.size() + adj_size);
  for (uint32_t i = 0; i < adj_size; ++i) {
    EdgeBody_t& body = body_buffer[i];
    if (skipping && body.get_dst() == saved_key) continue;
    if (body.get_marker()) {
      saved_key = body.get_dst();
      skipping = true;
      continue;
    }

    const EdgePropertyOffset_t property_offset = body.get_prop_pointer();
    const EdgePropertyOffset_t next_property_offset =
        body_buffer[i + 1].get_prop_pointer();
    if (next_property_offset < property_offset || property_size < 0 ||
        static_cast<std::streamoff>(next_property_offset) > property_size) {
      throw std::runtime_error("invalid SST property offsets in " +
                               sst->path);
    }
    const size_t property_length =
        static_cast<size_t>(next_property_offset - property_offset);
    EdgeProperty_t property(property_length, '\0');
    if (property_length != 0) {
      property_file.clear();
      property_file.seekg(property_offset);
      property_file.read(&property[0], property_length);
      if (static_cast<size_t>(property_file.gcount()) != property_length) {
        throw std::runtime_error("short read from SST property file: " +
                                 sst->path + "_p");
      }
    }
    edges.emplace_back(body.get_dst(), body.get_seq(), false,
                       std::move(property));
  }



  return Status::kOk;

}



/**

 * Returns an array of all outgoing edges of a vertex.

 */

bool LSMStore::get_edges(VertexId_t src, std::vector<Edge>& edges, SSTReadPattern pattern)

{

    const size_t result_begin = edges.size();

    // Pin one multi-version snapshot for the complete adjacency read. A full
    // memtable stays in this snapshot until its L0 SST has been published,
    // eliminating the detach/flush visibility gap.
    SuperVersion read_sv;
    std::vector<SSTableCache*>* current_l0 = fileMetaCache[0];
    if (FLAGS_support_mulversion) {
      get_superversion(read_sv);
      if (read_sv.version_memtable != nullptr &&
          read_sv.version_memtable->current_ != nullptr) {
        current_l0 = read_sv.version_memtable->current_->GetLevel0Files();
      }
    }

    bool is_large = FLAGS_large_vertex > 0 && IsLargeVertexFlagSet(src);
    const bool consolidated_large =
        is_large && consolidation_done_.load(std::memory_order_acquire);

    if (!consolidated_large &&
        !memtable_released_.load(std::memory_order_acquire)) {
        if (FLAGS_support_mulversion &&
            read_sv.version_memtable != nullptr) {
          for (MemTable* mem : read_sv.version_memtable->menTables) {
            if (mem != nullptr) mem->get_edges(src, edges);
          }
        } else {
          MemTable* mem = memTable_.load(std::memory_order_acquire);
          if (mem != nullptr) mem->get_edges(src, edges);
        }
    }

    // std::cout << "    finish mem phase: get_edges()" << std::endl;



  // [cleaned garbled comment]

    if (is_large) {
    LargeMemTable* large_mem = largeMemTable_.load(std::memory_order_acquire);

    if (large_mem != nullptr) {
      large_mem->get_edges(src, edges);
    }

    // BucketManager: in-memory buffer + base + delta chains
    size_t before = edges.size();
    bucket_manager_.GetEdges(src, edges);
    size_t after = edges.size();
    static std::atomic<uint64_t> bm_reads{0};
    uint64_t n = bm_reads.fetch_add(1) + 1;
    if (n % 500000 == 0) {
      fprintf(stderr, "[BM-READ] src=%lu edges_before=%zu edges_from_bm=%zu\n",
              (unsigned long)src, before, after - before);
    }
    if (after > before) {
      g_lv_index_hit.fetch_add(1, std::memory_order_relaxed);
    } else {
      g_lv_index_miss.fetch_add(1, std::memory_order_relaxed);
    }
    if (consolidated_large) {
      // Bucket-only after consolidation: skip the time-domain scan below.
      return true;
    }
    // Otherwise intentionally fall through to the regular SST scan below, so
    // that pre-promotion edges still living in LSM SSTs are also returned.
    }






    // A compacted-level index can be replaced while compaction retires its
    // old SST. Pin that index and its backing SST for the full level scan.
    vertex_rwlocks_[src].ReadLock();
    try {
    // Only L0 keeps searchable SSTableCache indexes. L1+ are addressed by
    // the per-vertex level index below.
    int levelNum = std::min<int>(1, fileMetaCache.size());

    for(int i = 0; i < levelNum; ++i) {

        std::vector<SSTableCache*>* level_files =
            (i == 0 ? current_l0 : fileMetaCache[i]);

        // find keys in SSTableCaches, from the one with biggest timestamp

        for(auto it = level_files->begin();

            it != level_files->end(); ++it) {

            // check if the src is in the range of the sstablecache

            if(src <= ((*it)->header).maxKey && src >= ((*it)->header).minKey) {

                int pos = (*it)->get(src);

                // std::cout << " pos=" << pos << " path=" << (*it)->path << std::endl;

                if(pos < 0 && i == 0) {

                  continue;

                } else if (pos < 0) {

                  break;

                }



                Status rs;

                uint32_t offset = ((*it)->indexes)[pos].offset;

                uint32_t next_offset = ((*it)->indexes)[pos+1].offset;



                if (FLAGS_OPEN_SSTDATA_CACHE == true) {

                  // std::cout << " ToDo get_edges..." << std::endl;

                  find_edges_from_sstdata_cache(offset, next_offset,

                                                (*it)->header.timeStamp, edges, pattern);

                } else {

                  std::ifstream* file;

                  if (file_handle_cache_.find((*it)->path)

                      != file_handle_cache_.end()) {

                    file = file_handle_cache_[(*it)->path];

                  } else {

                    file = new std::ifstream((*it)->path,

                                                 std::ios::binary|std::ios::in);

                    file_handle_cache_.emplace((*it)->path, file);

                  }

                  if(!file) {

                    printf("Lost file: %s", ((*it)->path).c_str());

                    exit(-1);

                  }



                  //  std::cout << " ToDo get_edges..." << std::endl;

                   find_edges_from_file_with_cache(offset, next_offset, file,

                                                   *it, edges);

                }



                if (it + 1 != level_files->end()

                    && src == ((*(it+1))->header).minKey) { // The edges of the large vertex may be squeezed to the next sst.

                  continue;

                } else {

                  break;

                }

            }



        }

    }

    auto append_indexed_level = [&](FileId_t file_id, uint32_t offset,
                                    uint32_t next_offset) {
      if (file_id == INVALID_File_ID || next_offset <= offset) return;
      if (!FLAGS_OPEN_SSTDATA_CACHE) {
        throw std::runtime_error(
            "compacted-level adjacency reads require OPEN_SSTDATA_CACHE");
      }
      find_edges_from_sstdata_cache(offset, next_offset, file_id, edges, pattern);
    };

    if (FLAGS_support_mulversion) {
      MulLevelIndex findex;
      findex.init();
#ifdef MMAP_DIFF_SIZE_LEVEL_INDEX
      int indexed_levels = 0;
      char* ptr = vid_to_mullevelIndex_.get_level_index_ptr_by_vid(
          src, indexed_levels);
      if (ptr != nullptr) {
        MulLevelIndexWithDiffSize level_index(ptr, indexed_levels);
        level_index.copy_to_old_index(findex);
      }
#else
      memcpy(&findex, &vid_to_mullevelIndex_[src], sizeof(MulLevelIndex));
#endif
      for (int level_id = 0; level_id < LEVEL_INDEX_SIZE; ++level_id) {
        append_indexed_level(findex.get_fileID(level_id),
                             findex.get_offset(level_id),
                             findex.get_next_offset(level_id));
      }
    } else {
      for (int level_id = 0; level_id < LEVEL_INDEX_SIZE; ++level_id) {
        LevelIndex& findex =
            vid_to_levelIndex_[src * LEVEL_INDEX_SIZE + level_id];
        append_indexed_level(findex.get_fileID(), findex.get_offset(),
                             findex.get_next_offset());
      }
    }
    } catch (...) {
      vertex_rwlocks_[src].ReadUnlock();
      throw;
    }
    vertex_rwlocks_[src].ReadUnlock();

    // Memtables, overlapping L0 files, compacted levels and buckets may all
    // contain a version of the same logical edge. Keep only the newest one.
    std::unordered_map<VertexId_t, Edge> newest;
    newest.reserve(edges.size() - result_begin);
    for (size_t i = result_begin; i < edges.size(); ++i) {
      Edge& edge = edges[i];
      auto found = newest.find(edge.destination());
      if (found == newest.end() ||
          edge.sequence() > found->second.sequence()) {
        newest.insert_or_assign(edge.destination(), std::move(edge));
      }
    }
    edges.resize(result_begin);
    std::vector<Edge> logical_edges;
    logical_edges.reserve(newest.size());
    for (auto& entry : newest) {
      Edge& edge = entry.second;
      if (!edge.marker() && edge.property() != "~DELETED~") {
        logical_edges.push_back(std::move(edge));
      }
    }
    std::sort(logical_edges.begin(), logical_edges.end(),
              [](const Edge& left, const Edge& right) {
                return left.destination() < right.destination();
              });
    edges.insert(edges.end(),
                 std::make_move_iterator(logical_edges.begin()),
                 std::make_move_iterator(logical_edges.end()));

    return true;

}



bool LSMStore::can_scan_bucket_ranges(VertexId_t src) const {
    return FLAGS_bucket_only_read && FLAGS_large_vertex > 0 &&
           consolidation_done_.load(std::memory_order_acquire) && IsLargeVertexFlagSet(src);
}

EdgeIterator LSMStore::get_bucket_scan_range(VertexId_t src, SequenceNumber_t seq,
                                              BucketDstRange range) {
    if (!can_scan_bucket_ranges(src) || range.begin > range.end)
        throw std::invalid_argument("invalid consolidated bucket scan range");
    return EdgeIterator(src, seq, range, &del_record_manager_, &bucket_manager_, sstdata_manager_);
}

EdgeIterator LSMStore::get_edges(VertexId_t src, const SequenceNumber_t seq,
                                const EdgeProjection projection, SSTReadPattern pattern) {
  auto& reader = read_views_.local();
  auto& local_sv_ = reader.view;

  bool is_large = FLAGS_large_vertex > 0 && IsLargeVertexFlagSet(src);

#ifdef DEBUG_COST

  std::chrono::steady_clock::time_point get_curr_version_timet1 = std::chrono::steady_clock::now();

#endif



  MemTable* mem = nullptr;

  int max_level = -1;

  if (FLAGS_support_mulversion== true) {

    // 1.new level index

    // {

    //   max_level = vertex_max_level_[src];

    //   if (max_level >= 3) {

    //     get_superversion();

    //     // [TEST] vertex_rwlocks_[src].ReadLock();

    //     memcpy(&(local_sv_.findex), &vid_to_mullevelIndex_[src],

    //           sizeof(MulLevelIndex));

    //     // [TEST] vertex_rwlocks_[src].ReadUnlock();

    //     max_level = vertex_max_level_[src]; // try get newest

    //   } else if (max_level >= 0) {

    //     get_superversion();

    //     // [TEST] vertex_rwlocks_[src].ReadLock();

    //     // memcpy(&(local_sv_.findex), &vid_to_mullevelIndex_[src], sizeof(MulLevelIndex));

    //     local_sv_.findex.copy_from_ptr(&vid_to_mullevelIndex_[src], max_level);

    //     // [TEST] vertex_rwlocks_[src].ReadUnlock();

    //     max_level = vertex_max_level_[src]; // try get newest

    //   }

    // }

    // 2.old level index

    {

      RefreshReadView(reader);

      // [TEST] vertex_rwlocks_[src].ReadLock();

#ifdef MMAP_DIFF_SIZE_LEVEL_INDEX

        // Single-snapshot + reader lock: the variable-size mapping
        // (vid -> level_num/array_id) is republished by compaction under the
        // vertex write lock; without the read lock a recycled slot can be
        // dereferenced as this vertex's entry (stale/deleted file id).
        vertex_rwlocks_[src].ReadLock();

        int level_num = 0;

        char* ptr = vid_to_mullevelIndex_.get_level_index_ptr_by_vid(src, level_num);

        if (ptr != nullptr) {

          MulLevelIndexWithDiffSize level_index = MulLevelIndexWithDiffSize(ptr, level_num);

          level_index.copy_to_old_index(local_sv_.findex);

        } else {

          // Reset ALL level slots: local_sv_.findex is a thread-local buffer
          // reused across queries. A src with no level-index entry (edges
          // still in the memtable/L0) must not read the previous query's
          // entries -- those can reference files already consumed/deleted by
          // compaction ("No found sstdatacache").
          local_sv_.findex.init();

          local_sv_.findex.set_level_num(0);

        }

        vertex_rwlocks_[src].ReadUnlock();

#elif defined(MMAP_COLD_HOT_LEVEL_INDEX)

        VertexId_t array_id= 0;

        int old_level_num = 0;

        char* ptr = vid_to_mullevelIndex_.

            get_level_index_ptr_by_vid(src, old_level_num, array_id);

        if (ptr != nullptr) {

          MulLevelIndexWithDiffSize level_index 

              = MulLevelIndexWithDiffSize(ptr, old_level_num);

          level_index.copy_to_old_index(local_sv_.findex);

        } else {

          // Reset ALL level slots (same reason as the DIFF_SIZE branch above).
          local_sv_.findex.init();

          local_sv_.findex.set_min_level_0_fid(0);

          local_sv_.findex.set_level_num(0);

        }

#else

  #ifdef FULL_FILE_INDEX

        vid_to_mullevelIndex_.copy_index_from_file(src, &local_sv_.findex);

  #else

        memcpy(&local_sv_.findex, &vid_to_mullevelIndex_[src], sizeof(MulLevelIndex));

  #endif

#endif

      // [TEST] // [TEST] vertex_rwlocks_[src].ReadUnlock();

      max_level = vertex_max_level_[src];

    }

  } else {

    if (!memtable_released_.load(std::memory_order_acquire)) {
      mem = memTable_.load(std::memory_order_acquire);
    }

  }



  // std::cout << " 1 iterate_find_first=" << iterate_find_first << " sec" << std::endl;



#ifdef DEBUG_COST

  std::chrono::steady_clock::time_point get_curr_version_timet2 = std::chrono::steady_clock::now();

  std::chrono::duration<double> get_curr_version_timetime_span = std::chrono::duration_cast<std::chrono::duration<double>>(get_curr_version_timet2 - get_curr_version_timet1);

  // query_time_find_property += query_time_find_propertytime_span.count();

  write_add(&get_curr_version_time, get_curr_version_timetime_span.count());

#endif



  return EdgeIterator{src, mem, fileMetaCache,

                      sstdata_manager_,

                      vid_to_levelIndex_,

                      &local_sv_,

                      &del_record_manager_,

                      &bucket_manager_,

                      max_level,
#ifdef NO_VIRTUAL
                      is_large,
                      consolidation_done_.load(std::memory_order_acquire)
                          && FLAGS_bucket_only_read,
#endif
                      seq, projection, pattern};
}



/**

 * Delete the given key-value pair if it exists.

 * Returns false iff the key is not found.

 */

Status LSMStore::del_edge(VertexId_t src, VertexId_t dis)

{

    std::string res_property;

    Status res = get_edge(src, dis, &res_property);

    if(res != Status::kOk) {

      return res;

    }

    res_property = "~DELETED~";

    put_edge(src, dis, res_property);

    return Status::kOk;

}



// Insert and delete edges separately

Status LSMStore::del_edge_sep(VertexId_t src, VertexId_t dis) {

    ScopedWriter writer(this);

    FileId_t fid = INVALID_File_ID;

    SequenceNumber_t eid = MAX_SEQ_ID;

    // get eid, fid

    Status res = get_edge(src, dis, fid, eid);

    if(res != Status::kOk) {

      return res;

    }



    SequenceNumber_t del_time = automic_get_global_seq(1);



    // std::cout << "fid=" << fid << " eid=" << eid

    //           << " time=" << del_time

    //           << std::endl;



    del_record_manager_.put_fid_and_record(fid, eid, del_time);



    return Status::kOk;

}



void LSMStore::print_memTable(std::string label) {

  MemTable* mem = memTable_.load(std::memory_order_acquire);

  mem->print(label);

}



SequenceNumber_t LSMStore::automic_get_global_seq(SequenceNumber_t num) {

  SequenceNumber_t temp_global_seq = __sync_fetch_and_add(&global_seq, num);

  return temp_global_seq;

}



SequenceNumber_t LSMStore::LastSequence() {

  return __atomic_load_n(&global_seq, __ATOMIC_ACQUIRE);

}



void LSMStore::SetLastSequence(SequenceNumber_t last_sequence) {

  __atomic_store_n(&global_seq, last_sequence, __ATOMIC_RELEASE);

}



MemTable* LSMStore::get_newmemTable() {
  while (true) {
    {
      std::lock_guard<std::mutex> lock(memtable_mux_);
      // An older snapshot can pin the first flushed table while a later one is reusable.
      const size_t candidates = free_menTables.size();
      for (size_t i = 0; i < candidates; ++i) {
        MemTable* table = free_menTables.front();
        if (!FLAGS_support_mulversion ||
            ((table->IsFlash() || !table->IsLive()) && table->Getref() == 0)) {
          table->reset();
          free_menTables.pop();
          return table;
        }
        free_menTables.push(table);
        free_menTables.pop();
      }
    }
    Sleep(0.0000001);
  }
}



LargeMemTable* LSMStore::get_newLargeMemTable() {

    // Sleep(1.00001);

    {
        std::unique_lock<std::mutex> lk(largeMemtable_mux_);
        // LargeMemTable instances are no longer created; never block forever
        // if this is called (all callers must handle nullptr).
        if (free_largeMemTables.empty()) {
            return nullptr;
        }
        largeMemtable_cv_.wait(lk, [this] { return !free_largeMemTables.empty(); });
        auto table = free_largeMemTables.front();
        free_largeMemTables.pop();
        table->reset();
        return table;
    }

}



void LSMStore::recycle_memTable(MemTable* table) {

  // [cleaned garbled comment]

    {

        std::unique_lock<std::mutex> lk(memtable_mux_);

        free_menTables.push(table);

    }

}



void LSMStore::recycle_LargeMemTable(LargeMemTable* table) {

  // [cleaned garbled comment]

    {

        std::unique_lock<std::mutex> lk(largeMemtable_mux_);

        free_largeMemTables.push(table);
        largeMemtable_cv_.notify_one();

    }

}



void LSMStore::check_vertex_id(VertexId_t vertex_id) {

    if (vertex_id >= vertex_id_.load(std::memory_order_relaxed))

        throw std::invalid_argument("The vertex id is invalid.");

}



// open

void LSMGraph::open(const std::string &dir,

                    size_t max_vertex_num,

                    LSMGraph **db) {

    // Preserve the passed vertex count for BucketManager dst-range partitioning
    // max_vertex_num passed from graphdata.node_num

    *db = new LSMStore(dir, max_vertex_num, FLAGS_thread_num, FLAGS_memtable_num);
}



void LSMStore::load_sstdatacache () {

    std::cout << "build sst_data_cache..." << std::endl;



    if (FLAGS_support_mulversion == true) {

      // update version

      l0_versionset_->VersionLock();

      fileMetaCache[0] = l0_versionset_->GetCurrent()->GetLevel0Files();

      l0_versionset_->VersionUnLock();

    }



    int levelNum = fileMetaCache.size();

    int file_num = 0;
    int loaded_num = 0;

    for(int i = 0; i < levelNum; ++i) {

        for(auto it = fileMetaCache[i]->begin();

            it !=fileMetaCache[i]->end();

            ++it) {

          loaded_num += sstdata_manager_.ensure_data(
              (*it)->header.timeStamp, (*it)->header.size,
              (*it)->path, (*it)->path + "_p", reinterpret_cast<uintptr_t>(*it));

          ++file_num;

        }

    }

    std::cout << "  levelNum=" << levelNum

              << " file_num=" << file_num
              << " newly_loaded=" << loaded_num
              << " reused=" << (file_num - loaded_num) << std::endl;

}



void LSMStore::static_edge_distribution() {

  std::cout << "-------------------------------------------------" << std::endl;

  // in file

  std::vector<int> filenum_of_vertex;

  std::vector<int> vertex_num_of_level(MAX_LEVEL+2, 0);

  int memtable_vertex_num = 0;

  MemTable* mem = memTable_.load(std::memory_order_acquire);

  for (VertexId_t vid = 0; vid < vertex_id_.load(std::memory_order_relaxed);

       vid++) {

    int cnt = 0;

    // memtable

    if (mem->get_vertex_adj(vid) != nullptr) {

      memtable_vertex_num++;

      cnt++;

      vertex_num_of_level[0]++;

    }

    // level-0

    for (auto it =fileMetaCache[0]->begin(); it !=fileMetaCache[0]->end();

         ++it) {

      if(vid <= ((*it)->header).maxKey && vid >= ((*it)->header).minKey) {

        int rs = (*it)->find(vid, 0, (*it)->indexes.size()-1);

        if (rs != -1) {

          cnt++;

          vertex_num_of_level[1]++;

        }

      }

    }

    // level>=1

    if (FLAGS_support_mulversion== false) {

      for (int levelID = 0; levelID < LEVEL_INDEX_SIZE; levelID++) {

        int index_id = vid * LEVEL_INDEX_SIZE + levelID;

        LevelIndex& findex = vid_to_levelIndex_[index_id];

        FileId_t fileID = findex.get_fileID();

        if (fileID == INVALID_File_ID) {

          continue;

        }

        cnt++;

        vertex_num_of_level[1 + levelID + 1]++;

      }

    } else {

#ifdef MMAP_DIFF_SIZE_LEVEL_INDEX

      char* ptr = vid_to_mullevelIndex_.get_level_index_ptr_by_vid(vid);

      int level_num = vid_to_mullevelIndex_.get_level_num_by_vid(vid);

      if (level_num > 0) {

        MulLevelIndexWithDiffSize level_index 

            = MulLevelIndexWithDiffSize(ptr, level_num);

        for (int i = 0; i < level_num; i++) {

          int levelID = level_index.get_level_id(i);

          vertex_num_of_level[1 + levelID]++;

        }

        cnt += level_num;

      }

#elif defined(MMAP_COLD_HOT_LEVEL_INDEX)

        VertexId_t array_id= 0;

        int old_level_num = 0;

        char* ptr = vid_to_mullevelIndex_.

            get_level_index_ptr_by_vid(vid, old_level_num, array_id);

        if (ptr != nullptr) {

          MulLevelIndexWithDiffSize level_index 

              = MulLevelIndexWithDiffSize(ptr, old_level_num);

          for (int i = 0; i < old_level_num; i++) {

            if (level_index.get_fileID(i) != INVALID_File_ID) {

              int levelID = level_index.get_level_id(i);

              vertex_num_of_level[1 + levelID]++;

              cnt += 1;

            }

          }

        }

#else

      MulLevelIndex findex = vid_to_mullevelIndex_[vid];

      for (int levelID = 0; levelID < LEVEL_INDEX_SIZE; levelID++) {

        FileId_t fileID = findex.get_fileID(levelID);

        if (fileID == INVALID_File_ID) {

          continue;

        }

        cnt++;

        vertex_num_of_level[1 + levelID + 1]++;

      }

#endif

    }

    if (cnt >= filenum_of_vertex.size()) {

      filenum_of_vertex.resize(cnt+1);

    }

    filenum_of_vertex[cnt]++;

  }

  std::cout << " file num of each vertex:" << std::endl;

  for (int i = 0; i < filenum_of_vertex.size(); i++) {

    std::cout << "   file_num=" << i

              << " vertex_num=" << filenum_of_vertex[i]

              << " rate=" << (filenum_of_vertex[i] * 1.0 /

              vertex_id_.load(std::memory_order_relaxed))

              << std::endl;

  }

  std::cout << "   memtable/all_vertex="

            << (memtable_vertex_num * 1.0 /

               vertex_id_.load(std::memory_order_relaxed))

            << std::endl;

  

  std::cout << "\n vertex num of each level: (-1 is memtable):" << std::endl;

  for (int i = 0; i < vertex_num_of_level.size(); i++) {

    std::cout << "   level=" << (i-1)

              << " vertex_num=" << vertex_num_of_level[i]

              << " rate=" << (vertex_num_of_level[i] * 1.0 /

              vertex_id_.load(std::memory_order_relaxed))

              << std::endl;

  }



  // count max level

  {

    std::cout << "\n max_level info of each vertex:"

              << std::endl;

    std::vector<VertexId_t> cnt_max_level(MAX_LEVEL+1, 0);

    for (VertexId_t i = 0; i < vertex_id_; i++) {

      cnt_max_level[vertex_max_level_[i]+1]++;

    }

    for (int i = 0; i < MAX_LEVEL+1; i++) {

      std::cout << "   max_level=" << (i-1)

                << " num=" << cnt_max_level[i]

                << " rate=" << cnt_max_level[i] * 1.0 / 

                vertex_id_.load(std::memory_order_relaxed)

                << std::endl;

    }

  }



  std::cout << "-------------------------------------------------" << std::endl;

}



// return max vertex_id actually used

VertexId_t LSMStore::get_max_vertex_num() {

  std::cout << "vertex_id_=" << vertex_id_.load(std::memory_order_relaxed)

            << std::endl;

  return vertex_id_.load(std::memory_order_relaxed);

}



bool LSMStore::GetCompactionState() {

  return compactor_.GetState();

}



void LSMStore::WaitForBackgroundFlush() {
  const auto started = std::chrono::steady_clock::now();
  // Preserve terminal write-phase behavior used by the existing load/seal
  // workflow. OnlineCheckpoint calls DrainBackgroundFlushes directly so its
  // page reclaimer remains alive after the checkpoint.
  bucket_manager_.StopCompactionTimer();
  StopSSTPageReclaimer();

  DrainBackgroundFlushes();
  const auto finished = std::chrono::steady_clock::now();
  const auto elapsed_us = std::chrono::duration_cast<
      std::chrono::microseconds>(finished - started).count();
  seal_wait_background_time_us_.fetch_add(
      static_cast<uint64_t>(elapsed_us), std::memory_order_relaxed);
}

void LSMStore::StopSSTPageReclaimer() {
  sst_page_release_stop_.store(true, std::memory_order_release);
  sst_page_release_cv_.notify_all();
  if (sst_page_release_thread_.joinable()) {
    sst_page_release_thread_.join();
  }
}

void LSMStore::DrainBackgroundFlushes(bool wait_for_compaction) {

  // Wait for all background flush tasks to complete

  while (pending_bg_tasks_.load(std::memory_order_acquire) > 0) {

    std::this_thread::sleep_for(std::chrono::microseconds(200));

  }

  while (wait_for_compaction &&
         pending_bg_compaction_tasks_.load(std::memory_order_acquire) > 0) {
    std::this_thread::sleep_for(std::chrono::microseconds(200));
  }

  // Wait for compaction to finish

  while (wait_for_compaction && GetCompactionState()) {

    std::this_thread::sleep_for(std::chrono::microseconds(200));

  }

}

void LSMStore::RotateMemTableForCheckpoint() {
  MemTable* old_mem = memTable_.load(std::memory_order_acquire);
  if (old_mem == nullptr) return;

  // Even an empty active table owns a pre-reserved sequence interval. Move
  // that interval above the checkpoint cut so a post-cut small edge cannot
  // receive a sequence that belongs to the stable snapshot.
  if (old_mem->GetListLength() == 0) {
    old_mem->SetStartTime(
        automic_get_global_seq(old_mem->GetMaxEdgeNum()));
    return;
  }

  MemTable* new_mem = get_newmemTable();
  new_mem->SetStartTime(
      automic_get_global_seq(new_mem->GetMaxEdgeNum()));
  new_mem->SetLive(true);
  new_mem->SetFid(__sync_fetch_and_add(&currentTime, 1));
  memTable_.store(new_mem, std::memory_order_release);
  memtable_cv_.notify_all();

  l0_versionset_->VersionLock();
#ifndef VM_RW_LOCK
  std::shared_ptr<VersionAndMemTable> old_vm =
      std::atomic_load(&sv_.version_memtable);
#else
  std::shared_ptr<VersionAndMemTable> old_vm;
  {
    std::shared_lock read_lock(sv_.vm_rw_mtx);
    old_vm = sv_.version_memtable;
  }
#endif
  auto new_vm = std::make_shared<VersionAndMemTable>();
  new_vm->batch_insert_tb(old_vm->menTables);
  new_vm->batch_insert_large_tb(old_vm->largeMemTables);
  new_vm->set_vs(old_vm->current_);
  new_vm->insert_tb(new_mem);
#ifndef VM_RW_LOCK
  std::atomic_store(&sv_.version_memtable, new_vm);
#else
  {
    std::unique_lock write_lock(sv_.vm_rw_mtx);
    sv_.version_memtable = new_vm;
  }
#endif
  global_version_id_.fetch_add(1, std::memory_order_acq_rel);
  l0_versionset_->VersionUnLock();

  pending_bg_tasks_.fetch_add(1, std::memory_order_release);
  worker_pool.enqueue([this, old_mem]() {
    const auto started = std::chrono::steady_clock::now();
    RunBackgroundTask("memtable flush", [&] {
      old_mem->save2eSSTable(dataDir, currentTime, fileMetaCache[0], &maintenance_io_.memtable_l0);
    });
    const auto finished = std::chrono::steady_clock::now();
    const auto elapsed_us = std::chrono::duration_cast<
        std::chrono::microseconds>(finished - started).count();
    background_memtable_flush_count_.fetch_add(
        1, std::memory_order_relaxed);
    background_memtable_flush_time_us_.fetch_add(
        static_cast<uint64_t>(elapsed_us), std::memory_order_relaxed);
    recycle_memTable(old_mem);
    pending_bg_compaction_tasks_.fetch_add(1, std::memory_order_release);
    worker_pool.enqueue([this]() {
      RunBackgroundTask("compaction", [this] { compactor_.MaybeScheduleCompaction(); });
      pending_bg_compaction_tasks_.fetch_sub(1, std::memory_order_release);
    });
    pending_bg_tasks_.fetch_sub(1, std::memory_order_release);
  });
}

void LSMStore::PublishMinRetainedSequence() {
  min_retained_seq_.store(retained_checkpoints_.empty()
      ? kNoRetainedCheckpoint : *retained_checkpoints_.begin(),
      std::memory_order_release);
}

void LSMStore::ReleaseCheckpoint(SequenceNumber_t cut) {
  std::lock_guard<std::mutex> checkpoint_lock(checkpoint_mu_);
  if (retained_checkpoints_.erase(cut)) PublishMinRetainedSequence();
}

SequenceNumber_t LSMStore::OnlineCheckpoint() {
  std::unique_lock<std::mutex> checkpoint_lock(checkpoint_mu_);

  uint64_t epoch = write_gate_epoch_.load(std::memory_order_acquire);
  for (;;) {
    while ((epoch & 1u) != 0) {
      std::this_thread::yield();
      epoch = write_gate_epoch_.load(std::memory_order_acquire);
    }
    if (write_gate_epoch_.compare_exchange_weak(
            epoch, epoch + 1, std::memory_order_acq_rel,
            std::memory_order_acquire)) {
      break;
    }
  }

  const uint32_t old_slot = static_cast<uint32_t>((epoch >> 1u) & 1u);
  while (active_writers_[old_slot].load(std::memory_order_acquire) != 0) {
    std::this_thread::yield();
  }

  const SequenceNumber_t next_sequence = LastSequence();
  const SequenceNumber_t snapshot_sequence =
      next_sequence == 0 ? 0 : next_sequence - 1;
  // Threads holding an unused tail of a large-edge sequence batch must not
  // use that pre-cut range after writers are admitted again.
  sequence_generation_.fetch_add(1, std::memory_order_acq_rel);
  // No writer can race this transition. Existing bucket flushes may finish,
  // but post-cut writes will not enqueue an unbounded stream of new ones
  // while this checkpoint drains and persists its cut.
  bucket_manager_.PauseAutomaticFlushes();
  bucket_manager_.PauseBackgroundCompactionsAndWait();

  bool inserted_cut = false;
  try {
    RotateMemTableForCheckpoint();
    // Publish before reopening writers: post-cut updates must never become
    // compactable while the compactor still observes "no retained snapshot".
    inserted_cut = retained_checkpoints_.insert(snapshot_sequence).second;
    PublishMinRetainedSequence();
  } catch (...) {
    bucket_manager_.ResumeBackgroundCompactions();
    bucket_manager_.ResumeAutomaticFlushes();
    write_gate_epoch_.store(epoch + 2, std::memory_order_release);
    throw;
  }
  write_gate_epoch_.store(epoch + 2, std::memory_order_release);

  // Disk work happens after the short cut/rotation fence. Reads and writes
  // continue against the new memtable and bucket buffers while old state is
  // made durable.
  try {
    bucket_manager_.FlushAll(dataDir, currentTime);
    // L0 publication is the durability boundary. Do not wait for optional
    // post-cut compactions, which continuous writers may keep scheduling.
    DrainBackgroundFlushes(false);
  } catch (...) {
    if (inserted_cut) {
      retained_checkpoints_.erase(snapshot_sequence);
      PublishMinRetainedSequence();
    }
    bucket_manager_.ResumeBackgroundCompactions();
    bucket_manager_.ResumeAutomaticFlushes();
    throw;
  }
  bucket_manager_.ResumeBackgroundCompactions();
  bucket_manager_.ResumeAutomaticFlushes();
  std::cout << " [OnlineCheckpoint] durable snapshot_sequence="
            << snapshot_sequence << std::endl;
  return snapshot_sequence;
}



void LSMStore::ForceFlushMemTable() {
  MemTable* mem = memTable_.load(std::memory_order_acquire);
  if (mem != nullptr && mem->GetListLength() != 0) {
    std::cout << " [ForceFlushMemTable] flushing live memtable: "
              << mem->GetListLength() << " edges" << std::endl;
  // Same code path as a normal full-memtable flush: writes the L0 SST,
  // installs it into the version set (LogAndApply), and removes this memtable
  // from the version chain (remove_tb). The memtable is then reset in place
  // and stays as the live (empty) memtable for the read phase.
    mem->save2eSSTable(dataDir, currentTime, fileMetaCache[0], &maintenance_io_.memtable_l0);
    mem->reset();
  // Drain any compaction the flush scheduled so the read phase starts from a
  // stable version set.
    WaitForBackgroundFlush();
  }
  if (FLAGS_support_mulversion) {
    l0_versionset_->VersionLock();
    fileMetaCache[0] = l0_versionset_->GetCurrent()->GetLevel0Files();
    l0_versionset_->VersionUnLock();
  }
  std::cout << " [ForceFlushMemTable] done." << std::endl;
}

void LSMStore::register_large_vertex(VertexId_t vertex_id) {
  check_vertex_id(vertex_id);
  if (FLAGS_large_vertex == 0) {
    throw std::invalid_argument(
        "distributed large-vertex placement requires --large_vertex > 0");
  }
  std::unique_lock<std::shared_mutex> lock(large_vertex_set_mtx_);
  vertex_state_[vertex_id].fetch_or(kLargeVertexFlagBit,
                                    std::memory_order_relaxed);
  large_vertex_set_.insert(vertex_id);
}



void LSMStore::ReleaseMemTableMemory() {
  MemTable* live = memTable_.load(std::memory_order_acquire);
  const bool empty = live == nullptr || live->GetListLength() == 0;
  if (live != nullptr && empty) live->ReleaseWriteMemory();
  memtable_released_.store(empty, std::memory_order_release);
  std::unique_lock<std::mutex> lk(memtable_mux_);
  size_t n = free_menTables.size();
  for (size_t i = 0; i < n; i++) {
    MemTable* t = free_menTables.front();
    free_menTables.pop();
    t->ReleaseWriteMemory();
    free_menTables.push(t);
  }
}




void LSMStore::SaveLargeMemTable() {
  FinishWritePhase(false, true);
}

void LSMStore::ConsolidateLargeVertices() {
  FinishWritePhase(true, true);
}

void LSMStore::PrepareForBufferedReads() {
  FinishWritePhase(FLAGS_migrate_large_vertex, false);
}

void LSMStore::FinishWritePhase(bool migrate_large_vertices, bool flush_tails) {
  if (migrate_large_vertices) {
    std::cout << " [ConsolidateLargeVertices] migrating " << large_vertex_set_.size()
              << " large vertices from LSM into buckets" << std::endl;
    MigrateAllLargeVertexEdges();
    WaitForBackgroundFlush();
  }
  const auto tail_flush_started = std::chrono::steady_clock::now();
  if (flush_tails) {
    if (FLAGS_release_write_memory) ForceFlushMemTable();
    bucket_manager_.FlushAll(dataDir, currentTime);
  } else {
    bucket_manager_.WaitForBackgroundWrites();
    // The next L0 maintenance pass must use the version installed by natural flushes.
    if (FLAGS_support_mulversion) {
      l0_versionset_->VersionLock();
      fileMetaCache[0] = l0_versionset_->GetCurrent()->GetLevel0Files();
      l0_versionset_->VersionUnLock();
    }
    std::cout << "[BUFFERED_TAILS] memtable_edges=" << memTable_.load()->GetListLength()
              << " bucket_edges=" << bucket_manager_.BufferedEdgeCount() << std::endl;
  }
  const auto tail_flush_finished = std::chrono::steady_clock::now();
  seal_tail_flush_time_us_.store(
      flush_tails ? static_cast<uint64_t>(std::chrono::duration_cast<
          std::chrono::microseconds>(tail_flush_finished - tail_flush_started)
                                .count()) : 0,
      std::memory_order_relaxed);
  std::cout << " [SaveLargeMemTable] compacting delta chains..." << std::endl;
  std::chrono::steady_clock::time_point delta_t1 =
      std::chrono::steady_clock::now();
  CompactLargeVertexDeltas(1);
  std::chrono::steady_clock::time_point delta_t2 =
      std::chrono::steady_clock::now();
  std::chrono::duration<double> delta_span =
      std::chrono::duration_cast<std::chrono::duration<double>>(
          delta_t2 - delta_t1);
  last_delta_compaction_seconds_.store(
      delta_span.count(), std::memory_order_relaxed);
  seal_delta_compaction_time_us_.store(
      static_cast<uint64_t>(std::chrono::duration_cast<
          std::chrono::microseconds>(delta_t2 - delta_t1).count()),
      std::memory_order_relaxed);
  std::cout << " [SaveLargeMemTable] delta compaction time: "
            << delta_span.count() << " sec" << std::endl;
  std::cout << " [SaveLargeMemTable] done. total_deltas=" << bucket_manager_.GetTotalDeltaCount() << std::endl;
  // The write phase is over: hand its resident memory (mmap'd SST pages
  // touched by compaction, per-bucket buffer arenas) back to the OS so the
  // read phase has headroom under a tight memory cgroup.
  const auto release_started = std::chrono::steady_clock::now();
  ReleaseWritePhaseMemory();
  const auto release_finished = std::chrono::steady_clock::now();
  seal_release_memory_time_us_.store(
      static_cast<uint64_t>(std::chrono::duration_cast<
          std::chrono::microseconds>(release_finished - release_started)
                                .count()),
      std::memory_order_relaxed);
  if (migrate_large_vertices) {
    consolidation_done_.store(true, std::memory_order_release);
    std::cout << " [ConsolidateLargeVertices] done: large vertices are now bucket-only." << std::endl;
  }
}

MaintenanceStats LSMStore::GetMaintenanceStats() const {
  MaintenanceStats stats;
  stats.memtable_l0 = maintenance_io_.memtable_l0.Snapshot();
  for (size_t i = 0; i < stats.leveled.size(); ++i)
    stats.leveled[i] = maintenance_io_.leveled[i].Snapshot();
  stats.bucket_flush = maintenance_io_.bucket_flush.Snapshot();
  stats.bucket_compaction = maintenance_io_.bucket_compaction.Snapshot();
  stats.whole_file_compaction = maintenance_io_.whole_file_compaction.Snapshot();
  stats.background_flush_count =
      background_memtable_flush_count_.load(std::memory_order_relaxed) +
      bucket_manager_.GetBackgroundFlushCount();
  stats.background_flush_time_us =
      background_memtable_flush_time_us_.load(std::memory_order_relaxed) +
      bucket_manager_.GetBackgroundFlushTimeUs();
  stats.background_compaction_count =
      compactor_.GetCompletedCompactionCount() +
      bucket_manager_.GetBackgroundCompactionCount();
  stats.background_compaction_time_us =
      compactor_.GetCompletedCompactionTimeUs() +
      bucket_manager_.GetBackgroundCompactionTimeUs();
  stats.max_delta_chain = bucket_manager_.GetMaxDeltaChain();
  stats.bucket_read_triggered_compactions =
      bucket_manager_.GetReadTriggeredCompactionCount();
  stats.bucket_read_prefetch_vertices = bucket_manager_.GetReadPrefetchVertices();
  stats.bucket_read_prefetch_ranges = bucket_manager_.GetReadPrefetchRanges();
  stats.bucket_read_prefetch_bytes = bucket_manager_.GetReadPrefetchBytes();
  stats.current_delta_count = bucket_manager_.GetTotalDeltaCount();
  stats.seal_wait_background_time_us =
      seal_wait_background_time_us_.load(std::memory_order_relaxed);
  stats.seal_tail_flush_time_us =
      seal_tail_flush_time_us_.load(std::memory_order_relaxed);
  stats.seal_delta_compaction_time_us =
      seal_delta_compaction_time_us_.load(std::memory_order_relaxed);
  stats.seal_release_memory_time_us =
      seal_release_memory_time_us_.load(std::memory_order_relaxed);
  return stats;
}

// Fixed vertex universe from init through the diagnostic. Hold the lifecycle
// lock while inspecting arrays that final release/metadata trim can replace.
void LSMStore::DumpLiveDiagnosticMemory(std::ostream& out) {
  if (!FLAGS_diag_memory_objects) return;
  std::lock_guard<std::mutex> stable(diagnostic_memory_lifecycle_);
  DiagnosticMemory m;
  m.Range("vertex_futexes",vertex_futexes_,max_vertex_num_*sizeof(*vertex_futexes_));
  m.Range("vertex_rwlocks",vertex_rwlocks_,max_vertex_num_*sizeof(*vertex_rwlocks_));
  m.Range("vertex_state",vertex_state_,max_vertex_num_*sizeof(*vertex_state_));
  m.Range("vertex_max_level",vertex_max_level_,max_vertex_num_*sizeof(*vertex_max_level_));
#ifdef MMAP_DIFF_SIZE_LEVEL_INDEX
  vid_to_mullevelIndex_.DiagnosticRanges(m);
#endif
  compactor_.DiagnosticBufferRanges(m);
  {
    std::lock_guard<std::mutex> lock(memtable_mux_);
    for (const auto* table:memTable_list_) if (table) table->DiagnosticRanges(m);
  }
  {
    std::shared_lock<std::shared_mutex> lock(large_vertex_set_mtx_);
    m.Estimate("large_vertex_set",large_vertex_set_.bucket_count()*sizeof(void*)+
               large_vertex_set_.size()*sizeof(void*));
    for (const auto& key:large_vertex_set_) m.Range("large_vertex_set",&key,sizeof(key));
  }
  bucket_manager_.DiagnosticRanges(m);
  DiagnosticScratchRegistry::Dump(m,out);
  m.Print(out);
}

void LSMStore::DumpMemoryObjects(std::ostream& out) {
  std::lock_guard<std::mutex> checkpoint_lock(checkpoint_mu_);
  if (active_writers_[0].load(std::memory_order_acquire) != 0 ||
      active_writers_[1].load(std::memory_order_acquire) != 0 ||
      pending_bg_tasks_.load(std::memory_order_acquire) != 0 ||
      pending_bg_compaction_tasks_.load(std::memory_order_acquire) != 0 ||
      compactor_.GetState()) {
    throw std::logic_error("memory object probe requires quiescent store");
  }
  const auto object = [&](const char* name, const void* address, size_t bytes) {
    out << "{\"object\":\"" << name << "\",\"address\":"
        << reinterpret_cast<uintptr_t>(address) << ",\"bytes\":" << bytes << "}\n";
  };
  object("vertex_futexes", vertex_futexes_, max_vertex_num_ * sizeof(Futex));
  object("vertex_rwlocks", vertex_rwlocks_, max_vertex_num_ * sizeof(RWLock_t));
  object("vertex_state", vertex_state_, max_vertex_num_ * sizeof(*vertex_state_));
  object("vertex_max_level", vertex_max_level_, max_vertex_num_ * sizeof(Level_t));
#ifdef MMAP_DIFF_SIZE_LEVEL_INDEX
  vid_to_mullevelIndex_.DumpMemoryObjects(out);
#endif
  compactor_.DumpBufferMemoryObjects(out);
  // Use the complete ownership list, not just the live/free release traversal.
  // Copying the tiny queue observes membership without rotating the real queue.
  std::lock_guard<std::mutex> memtable_lock(memtable_mux_);
  std::unordered_set<const MemTable*> free_tables;
  auto free_queue = free_menTables;
  while (!free_queue.empty()) {
    free_tables.insert(free_queue.front());
    free_queue.pop();
  }
  const MemTable* live = memTable_.load(std::memory_order_acquire);
  for (size_t i = 0; i < memTable_list_.size(); ++i) {
    const MemTable* table = memTable_list_[i];
    if (table != nullptr)
      table->DumpMemoryObjects(out, i, table == live, free_tables.count(table) != 0);
  }
}

size_t LSMStore::ReleaseIdleCompactionBuffers() {
  std::lock_guard<std::mutex> checkpoint_lock(checkpoint_mu_);
  if (!write_memory_released_.load(std::memory_order_acquire) ||
      write_phase_.load(std::memory_order_acquire) ||
      active_writers_[0].load(std::memory_order_acquire) != 0 ||
      active_writers_[1].load(std::memory_order_acquire) != 0 ||
      pending_bg_tasks_.load(std::memory_order_acquire) != 0 ||
      pending_bg_compaction_tasks_.load(std::memory_order_acquire) != 0) {
    throw std::logic_error("compaction pool trim requires quiescent terminal seal");
  }
  const size_t released = compactor_.ReleaseIdleBuffersAfterSeal();
  std::cout << " [CompactionPoolTrim] released_bytes=" << released << std::endl;
  return released;
}

IndexSlotReorderResult LSMStore::ReorderIndexSlotsForReads() {
  std::lock_guard<std::mutex> checkpoint_lock(checkpoint_mu_);
  if (!write_memory_released_.load(std::memory_order_acquire) ||
      write_phase_.load(std::memory_order_acquire) ||
      active_writers_[0].load(std::memory_order_acquire) != 0 ||
      active_writers_[1].load(std::memory_order_acquire) != 0 ||
      pending_bg_tasks_.load(std::memory_order_acquire) != 0 ||
      pending_bg_compaction_tasks_.load(std::memory_order_acquire) != 0 ||
      !compactor_.SetState(false, true)) {
    throw std::logic_error("index slot reorder requires quiescent terminal seal");
  }
  IndexSlotReorderResult result;
  try {
#ifdef MMAP_DIFF_SIZE_LEVEL_INDEX
    result = vid_to_mullevelIndex_.ReorderSlotsByVertex();
#else
    throw std::runtime_error("index slot reorder requires MMAP_DIFF_SIZE_LEVEL_INDEX");
#endif
  } catch (...) {
    compactor_.SetState(true, false);
    throw;
  }
  // Later compactions stay correct: the moved slots lie past every slot handed
  // out before, so a writer's reserved batch never collides with them, and the
  // old slots are ordinary free-list entries.
  compactor_.SetState(true, false);
  return result;
}

void LSMStore::prefetch_edges(const VertexId_t* ids, size_t n, size_t gap_bytes,
                              EdgePrefetchStats* stats) {
  PrefetchFragments(ids, n, gap_bytes, false, stats);
}

void LSMStore::prefetch_properties(const VertexId_t* ids, size_t n, size_t gap_bytes,
                                   EdgePrefetchStats* stats) {
  PrefetchFragments(ids, n, gap_bytes, true, stats);
}

void LSMStore::prefetch_bucket_edges(const VertexId_t* ids, size_t n,
                                     size_t gap_bytes, EdgePrefetchStats* stats) {
  if (FLAGS_large_vertex == 0) return;
  static thread_local std::vector<VertexId_t> sources;
  sources.clear();
  for (size_t i = 0; i < n; ++i) {
    if (ids[i] < max_vertex_num_ && IsLargeVertexFlagSet(ids[i])) sources.push_back(ids[i]);
  }
  if (sources.empty()) return;
  // A native BFS batch is already sorted. Other callers may supply any order.
  if (!std::is_sorted(sources.begin(), sources.end())) std::sort(sources.begin(), sources.end());
  sources.erase(std::unique(sources.begin(), sources.end()), sources.end());
  bucket_manager_.PrefetchEdgeBodies(sources, gap_bytes, stats);
}

int LSMStore::CopySmallEdgeRanges(VertexId_t src, IndexedEdgeRange (&ranges)[LEVEL_INDEX_SIZE]) {
#ifdef MMAP_DIFF_SIZE_LEVEL_INDEX
  if (src >= max_vertex_num_ || (FLAGS_large_vertex > 0 && IsLargeVertexFlagSet(src))) return 0;
  int count = 0;
  vertex_rwlocks_[src].ReadLock();
  int levels = 0;
  char* ptr = vid_to_mullevelIndex_.get_level_index_ptr_by_vid(src, levels);
  if (ptr && levels > 0 && levels <= LEVEL_INDEX_SIZE) {
    MulLevelIndexWithDiffSize index(ptr, levels);
    for (int i = 0; i < levels; ++i) {
      const FileId_t fid = index.get_fileID(i);
      const uint32_t begin = index.get_offset(i), end = index.get_next_offset(i);
      if (fid != INVALID_File_ID && begin < end) ranges[count++] = {fid, begin, end};
    }
  }
  vertex_rwlocks_[src].ReadUnlock();
  return count;
#else
  return 0;
#endif
}

void LSMStore::prefetch_scan_edges(const VertexId_t* ids, size_t n, size_t gap_bytes,
                                   ScanPrefetchStats& stats) {
  static const size_t page = static_cast<size_t>(getpagesize());
  constexpr size_t max_request = 512 * 1024;
  constexpr size_t window_budget = 2 * 1024 * 1024;
  struct Run { FileId_t fid; size_t begin, end; };
  static thread_local std::vector<Run> runs;
  runs.clear();
  ++stats.windows;

  // Sources arrive in vertex order. Adjacent sources usually occupy adjoining
  // offsets in the same files. Coalesce these before sorting the remaining runs.
  std::array<size_t, LEVEL_INDEX_SIZE> previous;
  previous.fill(SIZE_MAX);
  for (size_t k = 0; k < n; ++k) {
    IndexedEdgeRange pieces[LEVEL_INDEX_SIZE];
    const int count = CopySmallEdgeRanges(ids[k], pieces);
    for (int i = 0; i < count; ++i) {
      const auto& piece = pieces[i];
      const size_t lo = piece.begin / page * page;
      const size_t hi = (size_t(piece.end) + page - 1) / page * page;
      if (previous[i] != SIZE_MAX) {
        Run& last = runs[previous[i]];
        if (piece.fid == last.fid && last.begin <= lo && lo <= last.end + gap_bytes) {
          last.end = std::max(last.end, hi);
          continue;
        }
      }
      previous[i] = runs.size();
      runs.push_back({piece.fid, lo, hi});
    }
  }
  std::sort(runs.begin(), runs.end(), [](const Run& a, const Run& b) {
    return a.fid != b.fid ? a.fid < b.fid : a.begin < b.begin;
  });
  size_t remaining = window_budget;
  for (size_t first = 0; first < runs.size();) {
    size_t stop = first + 1;
    while (stop < runs.size() && runs[stop].fid == runs[first].fid) ++stop;
    const bool present = sstdata_manager_.with_scan_file(runs[first].fid, [&](SSTDataCache& file) {
      auto view = file.AdjacencyReadMappings(SSTReadPattern::kScan);
      if (!view.bodies || view.bodies == reinterpret_cast<char*>(MAP_FAILED)) {
        ++stats.errors;
        return;
      }
      const size_t file_size = file.GetEdgeMappingSize();
      for (size_t i = first; i < stop;) {
        size_t lo = runs[i].begin, hi = runs[i].end;
        while (++i < stop && runs[i].begin <= hi + gap_bytes) hi = std::max(hi, runs[i].end);
        hi = std::min(hi, file_size);
        while (lo < hi) {
          if (remaining == 0) return;
          const size_t length = std::min({hi - lo, max_request, remaining});
          if (madvise(view.bodies + lo, length, MADV_WILLNEED) != 0) {
            ++stats.errors;
          } else {
            ++stats.ranges;
            stats.bytes += length;
          }
          // Charge page units so every subsequent start stays page-aligned.
          const size_t charged = (length + page - 1) / page * page;
          lo += charged;
          remaining -= charged;
        }
      }
    });
    if (!present) ++stats.retired_files;
    first = stop;
    if (!remaining) {
      ++stats.limited_windows;
      break;
    }
  }
}

void LSMStore::PrefetchFragments(const VertexId_t* ids, size_t n, size_t gap_bytes,
                                 bool properties, EdgePrefetchStats* stats) {
#ifdef MMAP_DIFF_SIZE_LEVEL_INDEX
  constexpr uintptr_t kPage = 4096;
  // One request never exceeds this: the kernel truncates a WILLNEED that is
  // longer than its read-ahead window.
  constexpr uintptr_t kMaxRequest = 1u << 20;
  static thread_local std::vector<std::pair<uintptr_t, uintptr_t>> runs;
  runs.clear();
  uint64_t vertices = 0;
  for (size_t k = 0; k < n; ++k) {
    const VertexId_t src = ids[k];
    IndexedEdgeRange pieces[LEVEL_INDEX_SIZE];
    const int count = CopySmallEdgeRanges(src, pieces);
    if (count == 0) continue;
    ++vertices;
    for (int i = 0; i < count; ++i) {
      SSTDataCache* cache = sstdata_manager_.find_data(pieces[i].fid);
      if (cache == nullptr) continue;
      char* base = cache->GetEdgeData();
      if (base == nullptr || base == reinterpret_cast<char*>(MAP_FAILED)) continue;
      uintptr_t first = reinterpret_cast<uintptr_t>(base) + pieces[i].begin;
      uintptr_t last = reinterpret_cast<uintptr_t>(base) + pieces[i].end;
      if (properties) {
        char* props = cache->GetPropertyData();
        if (props == nullptr || props == reinterpret_cast<char*>(MAP_FAILED)) continue;
        // The two offsets the iterator reads: a fragment's properties start
        // at its first body's offset and end at the offset of the body after
        // its last one (every edge file ends with a sentinel body).
        const uint64_t from = reinterpret_cast<const EdgeBody_t*>(first)->get_prop_pointer();
        const uint64_t to = std::min<uint64_t>(
            reinterpret_cast<const EdgeBody_t*>(last)->get_prop_pointer(),
            cache->GetPropertySize());
        if (from >= to) continue;
        first = reinterpret_cast<uintptr_t>(props) + from;
        last = reinterpret_cast<uintptr_t>(props) + to;
      }
      runs.emplace_back(first & ~(kPage - 1), (last + kPage - 1) & ~(kPage - 1));
    }
  }
  std::sort(runs.begin(), runs.end());
  uint64_t ranges = 0, bytes = 0;
  for (size_t i = 0; i < runs.size();) {
    const uintptr_t lo = runs[i].first;
    uintptr_t hi = runs[i].second;
    size_t j = i + 1;
    for (; j < runs.size() && runs[j].first <= hi + gap_bytes; ++j) {
      const uintptr_t joined = std::max(hi, runs[j].second);
      if (joined - lo > kMaxRequest) break;
      hi = joined;
    }
    // Advisory: an error (e.g. a hole between two mappings) is not a failure.
    (void)madvise(reinterpret_cast<void*>(lo), hi - lo, MADV_WILLNEED);
    ++ranges;
    bytes += hi - lo;
    i = j;
  }
  if (stats != nullptr) {
    stats->vertices += vertices;
    stats->ranges += ranges;
    stats->bytes += bytes;
  }
#else
  (void)ids; (void)n; (void)gap_bytes; (void)properties; (void)stats;
#endif
}

ReadIndexMetadataTrimResult LSMStore::TrimReadIndexMetadata() {
  std::lock_guard<std::mutex> checkpoint_lock(checkpoint_mu_);
  if (!write_memory_released_.load(std::memory_order_acquire) ||
      write_phase_.load(std::memory_order_acquire) ||
      active_writers_[0].load(std::memory_order_acquire) != 0 ||
      active_writers_[1].load(std::memory_order_acquire) != 0 ||
      pending_bg_tasks_.load(std::memory_order_acquire) != 0 ||
      pending_bg_compaction_tasks_.load(std::memory_order_acquire) != 0 ||
      !compactor_.SetState(false, true)) {
    throw std::logic_error("index metadata trim requires quiescent terminal seal");
  }
  ReadIndexMetadataTrimResult result;
  try {
#ifdef MMAP_DIFF_SIZE_LEVEL_INDEX
    std::unique_lock<std::mutex> diagnostic_lock(diagnostic_memory_lifecycle_,std::defer_lock);
    if (FLAGS_diag_memory_objects) diagnostic_lock.lock();
    result = vid_to_mullevelIndex_.TrimReadIndexMetadata();
#endif
    compactor_.SetState(true, false);
  } catch (...) {
    compactor_.SetState(true, false);
    throw;
  }
  const auto log = [](const char* object, int level_count,
                      const ReadIndexMetadataTrimResult::Component& part) {
    std::cout << "[ReadIndexMetadataTrim] {\"object\":\"" << object
              << "\",\"level_count\":" << level_count
              << ",\"logical_elements\":" << part.logical_elements
              << ",\"capacity_before_bytes\":" << part.capacity_before_bytes
              << ",\"capacity_after_bytes\":" << part.capacity_after_bytes << "}"
              << std::endl;
  };
  log("index_vid_directory", 0, result.directory);
  for (size_t i = 0; i < result.free_queues.size(); ++i)
    log("index_recycled_ids", static_cast<int>(i + 1), result.free_queues[i]);
  std::cout << "[ReadIndexMetadataTrim] {\"object\":\"total\",\"capacity_before_bytes\":"
            << result.capacity_before_bytes << ",\"capacity_after_bytes\":"
            << result.capacity_after_bytes << "}" << std::endl;
  return result;
}

void LSMStore::DropReadSSTPagesForDiagnostic() {
  std::lock_guard<std::mutex> checkpoint_lock(checkpoint_mu_);
  if (!write_memory_released_.load(std::memory_order_acquire) ||
      write_phase_.load(std::memory_order_acquire) ||
      active_writers_[0].load(std::memory_order_acquire) != 0 ||
      active_writers_[1].load(std::memory_order_acquire) != 0 ||
      pending_bg_tasks_.load(std::memory_order_acquire) != 0 ||
      pending_bg_compaction_tasks_.load(std::memory_order_acquire) != 0 ||
      !compactor_.SetState(false, true)) {
    throw std::logic_error("SST page drop requires quiescent terminal seal");
  }
  try {
    sstdata_manager_.release_mapped_pages();
    compactor_.SetState(true, false);
  } catch (...) {
    compactor_.SetState(true, false);
    throw;
  }
}

void LSMStore::ReleaseWritePhaseMemory() {
  if (FLAGS_release_write_memory == false) {
    return;
  }
  // OnlineCheckpoint leaves the reclaimer and write arenas alive. They are
  // stopped and released only by the terminal Seal path.
  StopSSTPageReclaimer();
  double rss_before = utils::get_memory_usage();
  // Keep the live table's edge arena and adjacency heads if it still holds readable edges.

  std::unique_lock<std::mutex> diagnostic_lock(diagnostic_memory_lifecycle_,std::defer_lock);
  if (FLAGS_diag_memory_objects) diagnostic_lock.lock();
  ReleaseMemTableMemory();
  // 2) SST file pages touched by compaction/flush during the write phase.
  sstdata_manager_.release_mapped_pages();
  // 3) Bucket write buffers.
  bucket_manager_.ReleaseBufferArenas();
  // 3b) The freed reserve arrays / arenas live in the glibc heap; free() does
  // not guarantee the memory is returned to the OS, so ask the allocator to
  // trim now. Without this the RSS that the read phase sees can stay several
  // GB above the actual live working set under a tight memory cgroup.
#if defined(__GLIBC__)
  malloc_trim(0);
#endif
  // Buffered readers still use the per-vertex locks.
  if (vertex_futexes_ != nullptr && memtable_released_.load(std::memory_order_acquire)
      && bucket_manager_.BufferedEdgeCount() == 0) {
    madvise(vertex_futexes_, max_vertex_num_ * sizeof(Futex), MADV_DONTNEED);
  }
  // 4) Re-fault the level-index pages LAST: every point query does one random
  //    64B access into this 2.46GB mmap region, so keeping it resident removes
  //    the dominant per-query cold-page fault; running it after (1)-(3) means
  //    the headroom freed there is what pays for the re-fault.
  vid_to_mullevelIndex_.WarmupIndexPages();
  write_memory_released_.store(true, std::memory_order_release);
  double rss_after = utils::get_memory_usage();
  std::cout << " [ReleaseWritePhaseMemory] RSS " << rss_before << "GB -> "
            << rss_after << "GB; released empty arenas and advised SST pages" << std::endl;
}

void LSMStore::print_all_file_info() {

  int levelNum = fileMetaCache.size();
  int file_num = 0;
  for(int i = 0; i < levelNum; ++i) {


    std::cout << " level_id=" << i

              << " file_num=" <<fileMetaCache[i]->size()

              << std::endl;

    for(auto it =fileMetaCache[i]->begin(); it !=fileMetaCache[i]->end();

        ++it) {

      std::cout << "  level=" << i

                << " minkey=" << (*it)->header.minKey

                << " maxkey=" << (*it)->header.maxKey

                << " fid=" << (*it)->header.timeStamp

                << std::endl;

      ++file_num;

    }

  }

  std::cout << "@file_num: " << file_num << std::endl;

}



SequenceNumber_t LSMStore::get_sequence() const {
  // Every sequence handed out so far lies below global_seq: a MemTable
  // reserves its whole range when it is created, and large-vertex writers
  // take their batches after that range. The live MemTable's own progress,
  // which this used to return while the MemTable was live, is therefore below
  // every large-vertex edge written since that MemTable was created, and a
  // read at it silently dropped those edges.
  return __atomic_load_n(&global_seq, __ATOMIC_ACQUIRE);
}



void LSMStore::debug() {

#ifdef MMAP_DIFF_SIZE_LEVEL_INDEX

  // debug: level index mmap diff size stats

  std::chrono::steady_clock::time_point debug_t1 = 

      std::chrono::steady_clock::now();



  MulLevelIndexArrayWrapper temp = MulLevelIndexArrayWrapper{"./", MMAP_INITIAL_SIZE >> 6};

  for (VertexId_t vid = 0; vid < vertex_id_.load(std::memory_order_relaxed); vid++) {

    temp.init(vid);

    int level_num = vid_to_mullevelIndex_.get_level_num_by_vid(vid);

    if (level_num > 0) {

      char* ptr = vid_to_mullevelIndex_.get_level_index_ptr_by_vid(vid);

      MulLevelIndexWithDiffSize level_index = MulLevelIndexWithDiffSize(ptr, level_num);



      VertexId_t array_id = 0;

      char* temp_ptr = 

        temp.get_new_level_index_ptr_by_vid_and_level_num(vid, level_num, array_id);

      MulLevelIndexWithDiffSize new_level_index = MulLevelIndexWithDiffSize(temp_ptr, level_num);

      for (int i = 0; i < level_num; i++) {

        memcpy(new_level_index.get_level_data_ptr(i),

                     level_index.get_level_data_ptr(i),

                     sizeof(MulLevelIndexWithDiffSize::LevelData));

      }

      temp.set_level_num_by_vid(vid, level_num);

      temp.set_array_id_by_vid(vid, array_id);

      new_level_index.set_min_level_0_fid(level_index.get_min_level_0_fid());

    }

  }

  vid_to_mullevelIndex_ = temp;



  std::chrono::steady_clock::time_point debug_t2 = 

      std::chrono::steady_clock::now();

  std::chrono::duration<double> debug_span =    

      std::chrono::duration_cast<std::chrono::duration<double>>(

        debug_t2 - debug_t1);

  std::cout << " debug sort index time=" << debug_span.count() << std::endl;



  std::cout << "finish clear level index......" << std::endl;

#endif

}



void LSMGraph::breakdown(const std::string& label) {

#ifdef DEBUG_COST

    // sec:

    std::cout << ("  @" + label + " query_time_mem: ") 

        << query_time_mem << std::endl;

    std::cout << ("  @" + label + "  query_time_file: ")  

        << query_time_file << std::endl;

    std::cout << ("  @" + label + "    query_time_find_index: ")  

        << query_time_find_index << std::endl;

    std::cout << ("  @" + label + "    query_time_find_edge: ")  

        << query_time_find_edge << std::endl;

    std::cout << ("  @" + label + "    query_time_find_property: ")  

        << query_time_find_property << std::endl;

    std::cout << ("  @" + label + "    find_all_iterator: ")  

        << find_all_iterator << std::endl;

    std::cout << ("  @" + label + "  compaction_time: ")  

        << compaction_time << std::endl;

    std::cout << ("  @" + label + "  get_curr_version_time: ")  

        << get_curr_version_time << std::endl;

    std::cout << ("  @" + label + "  iterate_memtable: ")  

        << iterate_memtable

        << std::endl;

    std::cout << ("  @" + label + "  iterate_level_0: ")  

        << iterate_level_0 << std::endl;

    std::cout << ("  @" + label + "  iterate_level_1: ")  

        << iterate_level_1 << std::endl;

    std::cout << ("  @" + label + "  iterate_find_first: ")  

        << iterate_find_first << std::endl;

    std::cout << ("  @" + label + "  iterate_check_entry_valid: ")  

        << iterate_check_entry_valid << std::endl;

#endif

}



void LSMStore::PrintSSTable() {



  int file_num = 0;

  for(int i = 0; i < fileMetaCache.size(); ++i) {

    int level_file_num = fileMetaCache[i]->size();

    for(auto it = fileMetaCache[i]->begin();

        it != fileMetaCache[i]->end(); ++it) {

      lsmgraph::print_ssTable((*it)->path, 100000);

      std::cout << "  level=" << i

                << " minkey=" << (*it)->header.minKey

                << " maxkey=" << (*it)->header.maxKey

                << " fid=" << (*it)->header.timeStamp

                << " ref=" << (*it)->Getref()

                << " index_num=" << (*it)->header.index_size

                << std::endl;

    }

    file_num += level_file_num;

    std::cout << " level_id=" << i

              << " file_num=" << fileMetaCache[i]->size()

              << std::endl;

  }

  std::cout << "@file_num: " << file_num << std::endl;

}



void LSMStore::AwaitWrite() {

  if (CheckState()) {

    // busy loop

    for (uint32_t tries = 0; tries < 120; ++tries) {

      if (!CheckState()) {

        return ;

      }

      asm volatile("pause");

    }



    // short wait



  // [cleaned garbled comment]

  // [cleaned garbled comment]

  // [cleaned garbled comment]

  // [cleaned garbled comment]



    // auto spin_begin = std::chrono::steady_clock::now();

    // auto iter_begin = spin_begin;



    // while ((iter_begin - spin_begin) <=std::chrono::microseconds(max_yield_usec)){

    //   std::this_thread::yield();

    //   if (CheckState()) {

    //     break;

    //   }

    //   auto now = std::chrono::steady_clock::now();

    //   if (now == iter_begin ||

    //       now - iter_begin >= std::chrono::microseconds(slow_yield_usec)) {

    //     // conservatively count it as a slow yield if our clock isn't

    //     // accurate enough to measure the yield duration

    //     ++slow_yield_count;

    //     if (slow_yield_count >= kMaxSlowYieldsWhileSpinning) {

    //       break;

    //     }

    //   }

    //   iter_begin = now;

    // }



    // long wait

  // [cleaned garbled comment]

  }

}



bool LSMStore::CheckState() const {

  // return compactor_.LargeJob() > 0;

  return fileMetaCache[0]->size() >= 2;

}



// ===== ��ȵ�?Delta ���ϲ� =====
// �� delta ����������ֵ�Ķ����?base + deltas �ϲ�Ϊһ���µ� base SST
void LSMStore::CompactLargeVertexDeltas(size_t delta_threshold) {
  if (delta_threshold == 0) return;
  bucket_manager_.CompactIfNeeded(dataDir, currentTime, delta_threshold);
}


void LSMStore::MigrateAllLargeVertexEdges() {
  std::unique_lock<std::shared_mutex> lk(large_vertex_set_mtx_);
  for (VertexId_t src : large_vertex_set_) {
    MigrateLargeVertexEdges(src);
  }
}

void LSMStore::MigrateLargeVertexEdges(VertexId_t src) {
  std::vector<Edge> edges;
  // Time-domain layer only: memtable + L0 + levels. Bucket edges are NOT read
  // here, otherwise the migration would re-write edges that are already in
  // buckets (doubling the consolidation work).
  get_edges_from_lsm(src, edges);
  VertexId_t max_vid = vertex_id_.load(std::memory_order_relaxed);
  // Dedup the same way the read path does (newest version per dst): the
  // collection above can see the same edge in the memtable, several L0 files
  // and a lower level, and re-putting duplicates would inflate the bucket
  // files. Buckets already keep their own (newer) write-phase copies; bucket
  // reads pick the newest seq overall.
  std::unordered_map<VertexId_t, Edge> best;
  for (Edge& e : edges) {
    if (e.property() == "~DELETED~") continue;
    VertexId_t dst = e.destination();
    if (dst >= max_vid) continue;
    auto it = best.find(dst);
    if (it == best.end() || e.sequence() > it->second.sequence()) {
      best[dst] = std::move(e);
    }
  }
  size_t put_cnt = 0;
  for (auto& kv : best) {
    const Edge& e = kv.second;
    // Preserve the original LSM seq: re-assigning a fresh seq here would
    // make the migrated copy newer than the readable snapshot
    // (get_sequence), and the iterator dedup would filter it out
    // (w.sequence() > seq_) -- the root cause of the missing large-vertex
    // edges in bucket-only reads.
    bucket_manager_.PutEdge(src, kv.first, e.property(), e.sequence(),
                               e.marker());
    ++put_cnt;
  }
  static std::atomic<uint64_t> dbg_total_read{0};
  static std::atomic<uint64_t> dbg_total_put{0};
  uint64_t total_read = dbg_total_read.fetch_add(edges.size()) + edges.size();
  uint64_t total_put = dbg_total_put.fetch_add(put_cnt) + put_cnt;
  if (total_read <= 1000 || total_read % 5000000 == 0) {
    fprintf(stderr,
            "[MIGRATE] src=%lu read=%zu put=%zu | total read=%lu put=%lu\n",
            (unsigned long)src, edges.size(), put_cnt,
            (unsigned long)total_read, (unsigned long)total_put);
  }
}

void LSMStore::get_edges_from_lsm(VertexId_t src, std::vector<Edge>& edges) {
  // 1. Live memtables -- the same view the iterator uses (all retained
  // memtables in the current superversion, not just the active one), so the
  // migration sees every edge the read path sees.
  std::shared_ptr<VersionAndMemTable> vm;
  {
    std::shared_lock<std::shared_mutex> r_lock(sv_.vm_rw_mtx);
    vm = sv_.version_memtable;
  }
  if (vm != nullptr) {
    for (auto tb : vm->menTables) {
      if (tb != nullptr) tb->get_edges(src, edges);
    }
  }

  // Append one src's edges from an SST file range (regular LSMGraph layout:
  // header at end, bodies at file start; offsets are body-relative).
  auto append_sst_range = [&](SSTDataCache* data, uint32_t offset,
                              uint32_t next_offset) {
    if (data == nullptr || next_offset <= offset) return;
    size_t edge_count = (next_offset - offset) / sizeof(EdgeBody_t);
    const EdgeBody_t* bodies =
        reinterpret_cast<const EdgeBody_t*>(data->GetEdgeData() + offset);
    const char* props = data->GetPropertyData();
    for (size_t k = 0; k < edge_count; ++k) {
      const EdgeBody_t& b = bodies[k];
      EdgePropertyOffset_t off = b.get_prop_pointer();
      EdgePropertyOffset_t nxt = bodies[k + 1].get_prop_pointer();
      EdgeProperty_t prop;
      if (nxt > off) prop.assign(props + off, nxt - off);
      edges.emplace_back(b.get_dst(), b.get_seq(), b.get_marker(),
                         std::move(prop));
    }
  };

  // 2. L0 files: L0 SSTableCaches keep their in-memory indexes. L0 files
  // overlap in src ranges, so a src can have edges in several of them; scan
  // all of them (MigrateLargeVertexEdges dedups by dst afterwards).
  // Keep the L0 files alive through the retained version snapshot.
  std::vector<SSTableCache*> empty_migration_l0;
  auto* migration_l0 = (vm != nullptr && vm->current_ != nullptr)
      ? vm->current_->GetLevel0Files() : &empty_migration_l0;
  for (auto it = migration_l0->begin();
       it != migration_l0->end(); ++it) {
    SSTableCache* sst = *it;
    if (src > sst->header.maxKey || src < sst->header.minKey) continue;
    int pos = sst->get(src);
    if (pos < 0) continue;
    SSTDataCache* data = nullptr;
    try {
      data = sstdata_manager_.get_data(sst->header.timeStamp);
    } catch (...) {}
    append_sst_range(data, sst->indexes[pos].offset,
                     sst->indexes[pos + 1].offset);
  }

  // 3. Levels >= 1 via the level index. Compaction output files do NOT keep
  // their in-memory indexes (the level index is authoritative), so scanning
  // fileMetaCache with sst->get(src) would find nothing there.
#ifdef MMAP_DIFF_SIZE_LEVEL_INDEX
  MulLevelIndex findex; findex.init();
  {
    vertex_rwlocks_[src].ReadLock();
    int lv = 0;
    char* ptr = vid_to_mullevelIndex_.get_level_index_ptr_by_vid(src, lv);
    if (ptr != nullptr) {
      MulLevelIndexWithDiffSize li(ptr, lv);
      li.copy_to_old_index(findex);
    }
    vertex_rwlocks_[src].ReadUnlock();
  }
#else
  MulLevelIndex& findex = vid_to_mullevelIndex_[src];
#endif
  for (int levelID = 0; levelID < LEVEL_INDEX_SIZE; ++levelID) {
    FileId_t fileID = findex.get_fileID(levelID);
    if (fileID == INVALID_File_ID) continue;
    SSTDataCache* data = nullptr;
    try {
      data = sstdata_manager_.get_data(fileID);
    } catch (...) {}
    append_sst_range(data, findex.get_offset(levelID),
                     findex.get_next_offset(levelID));
  }
}

void LSMStore::ForceCompactL0() {
  int file_num = (int)fileMetaCache[0]->size();
  if (file_num == 0) return;
  std::cout << " [ForceCompactL0] compacting " << file_num << " L0 files..." << std::endl;
  compactor_.ForceCompactL0();
  while (GetCompactionState()) std::this_thread::sleep_for(std::chrono::microseconds(200));
  std::cout << " [ForceCompactL0] done. L0 remaining: " << (int)fileMetaCache[0]->size() << std::endl;
}

}  // namespace lsmgraph
