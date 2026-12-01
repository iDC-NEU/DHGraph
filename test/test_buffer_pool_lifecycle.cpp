#include "core/cache/BufferManager.h"

#include <atomic>
#include <cstring>
#include <filesystem>
#include <iostream>
#include <stdexcept>
#include <thread>

namespace {
void Require(bool ok, const char* message) {
  if (!ok) throw std::runtime_error(message);
}

struct Cell {
  static int live;
  int value = 0;
  Cell() { ++live; }
  ~Cell() { --live; }
};
int Cell::live = 0;

void CheckLifecycle() {
  lsmgraph::BufferSet<Cell> pool(2, 8);
  Require(Cell::live == 16, "initial allocation count");
  Cell* busy = pool.alloc();
  busy[7].value = 91;
  Require(pool.ReleaseIdleBuffers() == 8 * sizeof(Cell), "trim idle bytes");
  Require(Cell::live == 8 && busy[7].value == 91, "trim destroyed busy buffer");
  auto stats = pool.GetStats();
  Require(stats.allocated_buffers == 1 && stats.idle_buffers == 0,
          "busy allocation must remain tracked");
  Require(pool.ReleaseIdleBuffers() == 0, "repeated busy trim");

  Cell* grown = pool.alloc();
  Require(grown != busy && Cell::live == 16, "growth with checked-out buffer");
  pool.free(busy);
  pool.free(grown);
  Require(pool.ReleaseIdleBuffers() == 16 * sizeof(Cell), "trim returned buffers");
  Require(Cell::live == 0 && pool.free_num() == 0, "full trim state");
  Require(pool.ReleaseIdleBuffers() == 0, "idempotent trim");

  Cell* reused = pool.alloc();
  reused[7].value = 27;
  Require(Cell::live == 8 && reused[7].value == 27, "allocation after full trim");
  pool.free(reused);  // Destructor must still own and destroy this buffer.
}

void CheckZeroCapacity() {
  lsmgraph::BufferSet<int> lazy(0, 4);
  int* value = lazy.alloc();
  value[3] = 42;
  Require(lazy.GetStats().allocated_bytes == 4 * sizeof(int), "empty pool growth");
  Require(lazy.ReleaseIdleBuffers() == 0 && value[3] == 42, "busy lazy allocation");
  lazy.free(value);
  Require(lazy.ReleaseIdleBuffers() == 4 * sizeof(int), "lazy trim");

  lsmgraph::BufferSet<int> zero_size;
  bool rejected = false;
  try { zero_size.alloc(); } catch (const std::logic_error&) { rejected = true; }
  Require(rejected, "zero-sized pool must reject allocation");
  rejected = false;
  try { lsmgraph::BufferSet<int> negative(-1, 4); }
  catch (const std::invalid_argument&) { rejected = true; }
  Require(rejected, "negative capacity must be rejected");
}

void CheckConcurrentTrim() {
  lsmgraph::BufferSet<int> pool(2, 16);
  std::atomic<bool> done{false};
  std::atomic<bool> valid{true};
  std::thread borrower([&] {
    for (int i = 0; i < 2000; ++i) {
      int* value = pool.alloc();
      value[0] = i;
      value[15] = ~i;
      std::this_thread::yield();
      if (value[0] != i || value[15] != ~i) valid.store(false);
      pool.free(value);
    }
    done.store(true);
  });
  do { pool.ReleaseIdleBuffers(); std::this_thread::yield(); }
  while (!done.load());
  borrower.join();
  Require(valid.load(), "concurrent trim changed a checked-out buffer");
  const auto before = pool.GetStats();
  Require(before.allocated_buffers == before.idle_buffers, "all buffers returned");
  Require(pool.ReleaseIdleBuffers() == before.allocated_bytes, "final trim accounting");
}

void CheckIndexMetadataTrim() {
  const auto dir = std::filesystem::temp_directory_path() /
      ("index-metadata-trim-" + std::to_string(getpid()));
  Require(std::filesystem::create_directory(dir), "fixture directory already exists");
  std::cout << "index trim fixture=" << dir << '\n';
  {
    lsmgraph::MulLevelIndexArrayWrapper index(dir.string(), 64);
    // Exercise the real directory growth path, independently of mmap growth.
    for (uint64_t vid = 0; vid < 91; ++vid) index.init(vid);
    struct Slot {
      char* pointer;
      std::vector<char> bytes;
    };
    std::array<std::vector<Slot>, MAX_LEVEL - 1> slots;
    std::vector<std::pair<int, char*>> published(91, {0, nullptr});
    const std::vector<uint64_t> recycled{19, 4, 23, 2, 17, 11, 29, 8, 14, 21};
    const std::vector<uint64_t> keep{0, 1, 3, 5, 6, 7};
    for (int level = 1; level < MAX_LEVEL; ++level) {
      const size_t bytes = lsmgraph::MulLevelIndexWithDiffSize::get_element_size(level);
      for (uint64_t id = 0; id < 32; ++id) {
        uint64_t actual = ~uint64_t{0};
        char* ptr = index.get_new_level_index_ptr_by_vid_and_level_num(0, level, actual);
        Require(actual == id, "initial monotonic slot allocation");
        std::memset(ptr, 0, bytes);
        lsmgraph::MulLevelIndexWithDiffSize view(ptr, level);
        for (int part = 0; part < level; ++part)
          view.set_level_data(part, part + 1, 1000 + id * 4 + part,
                              id * 10 + part, id * 10 + part + 1);
        slots[level - 1].push_back({ptr, std::vector<char>(ptr, ptr + bytes)});
      }
      for (size_t n = 0; n < keep.size(); ++n) {
        const uint64_t vid = (level - 1) * keep.size() + n;
        index.set_level_num_by_vid(vid, level);
        index.set_array_id_by_vid(vid, keep[n]);
        published[vid] = {level, slots[level - 1][keep[n]].pointer};
      }
      for (auto id : recycled) index.recycle_array_id_by_array_id(level, id);
      // Leave 8 entries in a vector that previously held 10. These pops must
      // keep their minimum-ID priority before and after capacity relocation.
      for (uint64_t expected : {2, 4}) {
        uint64_t actual = ~uint64_t{0};
        index.get_new_level_index_ptr_by_vid_and_level_num(0, level, actual);
        Require(actual == expected, "pre-trim recycled heap order");
      }
    }
    index.set_level_num_by_vid(85, 4);
    index.set_array_id_by_vid(85, 31);
    published[85] = {4, slots[3][31].pointer};

    const auto verify = [&] {
      for (size_t vid = 0; vid < published.size(); ++vid) {
        int level = -1;
        const char* ptr = index.get_level_index_ptr_by_vid(vid, level);
        Require(level == published[vid].first && ptr == published[vid].second,
                "trim changed directory contents or mmap slot address");
      }
      for (const auto& group : slots)
        for (const auto& slot : group)
          Require(std::memcmp(slot.pointer, slot.bytes.data(), slot.bytes.size()) == 0,
                  "trim changed mmap slot content");
    };
    verify();
    const auto result = index.TrimReadIndexMetadata();
    Require(result.directory.logical_elements == 91, "trim changed directory size");
    Require(result.directory.capacity_before_bytes > result.directory.logical_elements * 8,
            "fixture must exercise directory spare capacity");
    size_t before = result.directory.capacity_before_bytes;
    size_t after = result.directory.capacity_after_bytes;
    for (const auto& queue : result.free_queues) {
      Require(queue.logical_elements == 8, "trim changed recycled queue size");
      Require(queue.capacity_after_bytes <= queue.capacity_before_bytes,
              "trim increased queue capacity");
      before += queue.capacity_before_bytes;
      after += queue.capacity_after_bytes;
    }
    Require(before == result.capacity_before_bytes && after == result.capacity_after_bytes,
            "metadata trim byte accounting");
    // shrink_to_fit is advisory: semantics remain valid even if an STL keeps
    // capacity. Print the measured result instead of promising reclaimed RSS.
    Require(after <= before, "metadata trim increased total capacity");
    std::cout << "index trim capacity_before_bytes=" << before
              << " capacity_after_bytes=" << after << '\n';
    verify();
    for (int level = 1; level < MAX_LEVEL; ++level) {
      for (uint64_t expected : {8, 11, 14, 17, 19, 21, 23, 29, 32}) {
        uint64_t actual = ~uint64_t{0};
        index.get_new_level_index_ptr_by_vid_and_level_num(0, level, actual);
        Require(actual == expected, "post-trim heap order or monotonic ID changed");
      }
      index.recycle_array_id_by_array_id(level, 19);
      index.recycle_array_id_by_array_id(level, 8);
      for (uint64_t expected : {8, 19}) {
        uint64_t actual = ~uint64_t{0};
        index.get_new_level_index_ptr_by_vid_and_level_num(0, level, actual);
        Require(actual == expected, "post-trim allocator cannot recycle again");
      }
    }
    const auto empty_queues = index.TrimReadIndexMetadata();
    for (const auto& queue : empty_queues.free_queues)
      Require(queue.logical_elements == 0, "drained recycled queues must stay empty");
    index.init(91);  // Directory can still grow after shrink_to_fit.
    verify();
  }
  std::filesystem::remove_all(dir);
}
}  // namespace

int main(int argc, char** argv) {
  try {
    if (argc == 2 && std::string(argv[1]) == "--index-only") {
      CheckIndexMetadataTrim();
      std::cout << "index metadata trim passed\n";
      return 0;
    }
    Require(argc == 1, "unknown lifecycle test argument");
    CheckLifecycle();
    Require(Cell::live == 0, "pool destructor leaked a returned buffer");
    CheckZeroCapacity();
    CheckConcurrentTrim();
    std::cout << "buffer pool lifecycle passed\n";
    return 0;
  } catch (const std::exception& error) {
    std::cerr << "buffer pool lifecycle failed: " << error.what() << '\n';
    return 1;
  }
}
