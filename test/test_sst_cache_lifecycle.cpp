#include <array>
#include <vector>
#include <cerrno>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <memory>
#include <sstream>
#include <atomic>
#include <thread>
#include <stdexcept>
#include <string>
#include <sys/resource.h>
#include <fcntl.h>
#include <unistd.h>
#include "core/SSTable.h"

namespace {
void require(bool condition, const std::string& message) {
  if (!condition) throw std::runtime_error(message);
}
int descriptor_count() {
  int result = 0;
  for (int fd = 0; fd < 64; ++fd) result += fcntl(fd, F_GETFD) != -1;
  return result;
}
int mapping_count(const std::string& path) {
  std::ifstream maps("/proc/self/maps");
  require(maps.is_open(), "cannot inspect process mappings");
  int result = 0;
  std::string line;
  while (std::getline(maps, line)) result += line.find(path) != std::string::npos;
  return result;
}
struct Fixture {
  std::filesystem::path directory = std::filesystem::temp_directory_path() /
      ("db4-cache-lifecycle-" + std::to_string(getpid()));
  std::string edge, property;
  Fixture() {
    std::filesystem::create_directory(directory);
    edge = (directory / "7.sst").string();
    property = edge + "_p";
    std::ofstream(edge, std::ios::binary).write("edge", 4);
    std::ofstream(property, std::ios::binary).write("property", 8);
  }
  ~Fixture() { std::filesystem::remove_all(directory); }
};
void duplicates(const Fixture& f, bool exhaust = false) {
  const int before = descriptor_count();
  {
    lsmgraph::SSTDataManager manager;
    auto* original = new lsmgraph::SSTDataCache(f.edge, 1, f.property, uintptr_t{7});
    manager.put_data(7, original);
    const int mappings = mapping_count(f.directory.string());
    for (int i = 0; i < 100; ++i) {
      try {
        manager.put_data(7, new lsmgraph::SSTDataCache(f.edge, 1, f.property, uintptr_t{8}));
      } catch (const std::exception& error) {
        const int cause = errno;
        std::cerr << "[REPRO_OPEN_FAILURE] iteration=" << i << " errno=" << cause
                  << " message=" << error.what() << std::endl;
        throw;
      }
      require(manager.get_data(7) == original, "existing cache was replaced");
      if (!exhaust) require(descriptor_count() == before, "duplicate registration leaked descriptors");
    }
    manager.put_data(7, original);
    require(mapping_count(f.directory.string()) == mappings, "duplicate registration leaked mappings");
    require(std::string(original->GetEdgeData(), 4) == "edge", "edge mapping damaged");
    require(std::string(original->GetPropertyData(), 8) == "property", "property mapping damaged");
    manager.del_data(7);
    require(descriptor_count() == before, "registered cache did not close descriptors");
  }
  require(descriptor_count() == before, "manager teardown leaked descriptors");
}
// The edge file maps, then the property mapping fails (a directory cannot be
// mapped): the edge mapping must be released and no descriptor kept.
void partial_failure(const Fixture& f) {
  const std::string property_dir = (f.directory / "9.sst_p").string();
  std::filesystem::create_directory(property_dir);
  const int before = descriptor_count();
  const int mappings = mapping_count(f.directory.string());
  std::string error;
  try {
    lsmgraph::SSTDataCache cache(f.edge, 1, property_dir, uintptr_t{7});
  } catch (const std::exception& exception) { error = exception.what(); }
  require(!error.empty(), "property mapping should have failed");
  require(error.find(property_dir) != std::string::npos && error.find("errno=") != std::string::npos,
          "failure is missing errno or path: " + error);
  require(descriptor_count() == before, "failed constructor leaked a descriptor");
  require(mapping_count(f.directory.string()) == mappings, "failed constructor leaked a mapping");
}
// With no spare descriptor the load fails with EMFILE and names the file.
// With one spare it succeeds: each file is closed as soon as it is mapped.
void descriptor_budget(const Fixture& f) {
  const int before = descriptor_count();
  std::vector<int> filler;
  int fd;
  while ((fd = open("/dev/null", O_RDONLY)) != -1) filler.push_back(fd);
  require(errno == EMFILE && !filler.empty(), "could not reach descriptor soft limit");
  std::string error;
  try {
    lsmgraph::SSTDataCache cache(f.edge, 1, f.property, uintptr_t{7});
  } catch (const std::exception& exception) { error = exception.what(); }
  close(filler.back()); filler.pop_back();
  bool loaded = false;
  try {
    lsmgraph::SSTDataCache cache(f.edge, 1, f.property, uintptr_t{7});
    loaded = std::string(cache.GetPropertyData(), 8) == "property";
  } catch (const std::exception&) {}
  for (int held : filler) close(held);
  require(error.find("errno=24") != std::string::npos && error.find(f.edge) != std::string::npos,
          "open failure is missing errno or path: " + error);
  require(loaded, "a cache should load with a single spare descriptor");
  require(descriptor_count() == before, "descriptor budget test leaked descriptors");
}
// Far more caches than the soft limit (64) allows descriptors.
void many_caches(const Fixture& f) {
  const int before = descriptor_count();
  std::vector<std::unique_ptr<lsmgraph::SSTDataCache>> caches;
  for (int i = 0; i < 300; ++i) {
    const std::string edge = (f.directory / (std::to_string(100 + i) + ".sst")).string();
    std::ofstream(edge, std::ios::binary).write("edge", 4);
    std::ofstream(edge + "_p", std::ios::binary).write("property", 8);
    caches.emplace_back(new lsmgraph::SSTDataCache(edge, 1, edge + "_p", uintptr_t(100 + i)));
  }
  require(descriptor_count() == before, "live caches kept descriptors open");
  for (auto& cache : caches) {
    require(std::string(cache->GetEdgeData(), 4) == "edge" &&
            std::string(cache->GetPropertyData(), 8) == "property", "mapping damaged");
    cache->DropResidentPages();
    require(std::string(cache->GetPropertyData(), 8) == "property", "page drop lost data");
  }
  require(descriptor_count() == before, "page drop kept descriptors open");
  caches.clear();
  require(mapping_count(f.directory.string()) == 0, "released caches kept mappings");
}
std::string vm_flags(const char* address) {
  std::ifstream smaps("/proc/self/smaps");
  const auto target = reinterpret_cast<uintptr_t>(address);
  bool selected = false;
  std::string line;
  while (std::getline(smaps, line)) {
    uintptr_t begin, end;
    char dash;
    std::istringstream header(line);
    if ((header >> std::hex >> begin >> dash >> end) && dash == '-') {
      selected = begin <= target && target < end;
    } else if (selected && line.rfind("VmFlags:", 0) == 0) {
      return line + " ";
    }
  }
  throw std::runtime_error("missing mapping in /proc/self/smaps");
}

void scan_mapping(const Fixture& f) {
  using lsmgraph::SSTReadPattern;
  const int before = descriptor_count();
  {
    lsmgraph::SSTDataCache cache(f.edge, 1, f.property, uintptr_t{7});
    require(cache.AdjacencyReadMappings(SSTReadPattern::kScan).bodies == cache.GetEdgeData(),
            "a normal mapping already serves scans");
    cache.Advise(MADV_RANDOM);
    const auto point = cache.PointReadMappings(true);
    std::array<lsmgraph::SSTDataCache::ReadMappings, 8> views;
    std::vector<std::thread> readers;
    for (auto& view : views) {
      readers.emplace_back([&cache, slot = &view] {
        *slot = cache.AdjacencyReadMappings(SSTReadPattern::kScan);
      });
    }
    for (auto& reader : readers) reader.join();
    for (const auto& view : views) {
      require(view.bodies == views.front().bodies && view.properties == views.front().properties,
              "concurrent scans must share one normal view");
    }
    auto scan = views.front();
    require(scan.bodies != point.bodies && scan.bodies != cache.GetEdgeData(), "scan alias missing");
    require(cache.AdjacencyReadMappings(SSTReadPattern::kDefault).bodies == cache.GetEdgeData(),
            "ordinary traversal changed mappings");
    for (const char* address : {point.bodies, point.properties, cache.GetEdgeData(), cache.GetPropertyData()})
      require(vm_flags(address).find(" rr ") != std::string::npos, "random advice changed");
    for (const char* address : {scan.bodies, scan.properties}) {
      auto flags = vm_flags(address);
      require(flags.find(" rr ") == std::string::npos && flags.find(" sr ") == std::string::npos,
              "scan VMA does not have normal advice");
    }
    cache.DropResidentPages();
    require(std::string(scan.bodies, 4) == "edge" && std::string(scan.properties, 8) == "property",
            "scan views must retain their source after reclaim");
    require(descriptor_count() == before, "scan aliases kept file descriptors");
  }
  require(mapping_count(f.directory.string()) == 0, "scan teardown left mappings");
  {
    lsmgraph::SSTDataCache cache(f.edge, 1, f.property, uintptr_t{7});
    cache.Advise(MADV_RANDOM);
    std::filesystem::remove(f.property);
    const auto view = cache.AdjacencyReadMappings(SSTReadPattern::kScan);
    require(view.bodies == cache.GetEdgeData() && std::string(view.properties, 8) == "property",
            "retired files must fall back to their original byte mappings");
    require(mapping_count(f.directory.string()) == 2, "partial alias leaked its edge mapping");
  }
  require(descriptor_count() == before, "scan fallback leaked a descriptor");
}

void point_mapping(const Fixture& f) {
  const int before = descriptor_count();
  auto& fallbacks = lsmgraph::SSTDataCache::PointMappingFallbacks();
  {
    lsmgraph::SSTDataCache cache(f.edge, 1, f.property, uintptr_t{7});
    require(cache.PointReadMappings(false).bodies == cache.GetEdgeData(), "ordinary view changed");
    const auto random = cache.PointReadMappings(true);
    require(random.bodies != cache.GetEdgeData() && random.properties != cache.GetPropertyData(),
            "random mapping was not created");
    require(std::string(random.bodies, 4) == "edge" && std::string(random.properties, 8) == "property",
            "random mapping has wrong data");
    require(cache.PointReadMappings(true).bodies == random.bodies, "random mapping not reused");
    require(descriptor_count() == before, "random mapping kept a descriptor");
    require(mapping_count(f.directory.string()) == 4, "expected two ordinary and two random mappings");
    cache.DropResidentPages();
    require(std::string(random.properties, 8) == "property" && descriptor_count() == before,
            "page drop on random mapping failed");
  }
  require(mapping_count(f.directory.string()) == 0 && descriptor_count() == before,
          "random mapping not released");
  {
    const auto count = fallbacks.load();
    lsmgraph::SSTDataCache cache(f.edge, 1, f.property, uintptr_t{7});
    const std::string replacement = f.edge + ".new";
    std::ofstream(replacement, std::ios::binary).write("EDGE", 4);
    std::filesystem::rename(replacement, f.edge);  // same path, different file
    const auto views = cache.PointReadMappings(true);
    require(views.bodies == cache.GetEdgeData() && std::string(views.bodies, 4) == "edge",
            "random mapping attached to a replaced file");
    require(fallbacks.load() == count + 1, "fallback was not counted");
    cache.DropResidentPages();
    require(std::string(cache.GetEdgeData(), 4) == "edge", "replaced file changed the mapping");
  }
  {
    std::ofstream(f.edge, std::ios::binary | std::ios::trunc).write("edge", 4);
    const auto count = fallbacks.load();
    lsmgraph::SSTDataCache cache(f.edge, 1, f.property, uintptr_t{7});
    std::filesystem::remove(f.edge);
    const auto views = cache.PointReadMappings(true);
    require(views.bodies == cache.GetEdgeData() && std::string(views.bodies, 4) == "edge" &&
            fallbacks.load() == count + 1, "removed file should fall back to the ordinary mapping");
  }
  require(descriptor_count() == before, "point mapping test leaked descriptors");
}
#ifdef LSMG_CACHE_HAS_ENSURE_LOAD
void ensure_load(const Fixture& f) {
  const int before = descriptor_count();
  {
    lsmgraph::SSTDataManager manager;
    require(manager.ensure_data(7, 1, f.edge, f.property, uintptr_t{7}), "first load not inserted");
    auto* original = manager.get_data(7);
    for (int i = 0; i < 100; ++i) {
      // Invalid paths prove that an existing ID is reused before any open/stat.
      require(!manager.ensure_data(7, 1, f.edge + ".absent", f.property + ".absent", uintptr_t{8}),
              "repeat load inserted a second cache");
      require(manager.get_data(7) == original && descriptor_count() == before,
              "repeat load changed the cache or leaked descriptors");
    }
#ifndef LSMG_CACHE_SANITIZED
    std::vector<int> filler;
    int fd;
    while ((fd = open("/dev/null", O_RDONLY)) != -1) filler.push_back(fd);
    require(!manager.ensure_data(7, 1, f.edge, f.property, uintptr_t{8}),
            "an existing cache should load even with no spare descriptors");
    for (int held : filler) close(held);
#endif
    bool failed = false;
    try { manager.ensure_data(8, 1, f.edge + ".absent", f.property, uintptr_t{8}); }
    catch (const std::exception&) { failed = true; }
    require(failed, "missing file should fail");
    require(manager.ensure_data(8, 1, f.edge, f.property, uintptr_t{8}),
            "failed load left an unusable registry entry");
  }
  require(descriptor_count() == before, "ensure load leaked descriptors");
}
void concurrent_load(const Fixture& f) {
  const int before = descriptor_count();
  {
    lsmgraph::SSTDataManager manager;
    std::atomic<int> inserted{0};
    std::vector<std::thread> threads;
    for (int i = 0; i < 8; ++i) threads.emplace_back([&] {
      for (int n = 0; n < 100; ++n) {
        inserted += manager.ensure_data(7, 1, f.edge, f.property, uintptr_t{7});
      }
    });
    for (auto& thread : threads) thread.join();
    require(inserted == 1, "concurrent loaders registered the same ID more than once");
    require(descriptor_count() == before, "concurrent load leaked descriptors");
    require(mapping_count(f.directory.string()) == 2, "concurrent load leaked mappings");
    require(std::string(manager.get_data(7)->GetPropertyData(), 8) == "property", "concurrent load damaged data");
  }
  require(descriptor_count() == before, "concurrent manager teardown leaked descriptors");
}
void mapping_failure(const Fixture& f) {
  const int before = descriptor_count();
  const int mappings = mapping_count(f.directory.string());
  std::ofstream(f.property, std::ios::binary | std::ios::trunc).close();
  for (int i = 0; i < 20; ++i) {
    std::string error;
    try { lsmgraph::SSTDataCache cache(f.edge, 1, f.property, uintptr_t{7}); }
    catch (const std::exception& exception) { error = exception.what(); }
    require(error.find("errno=22") != std::string::npos, "zero-sized mmap should report EINVAL");
    require(descriptor_count() == before && mapping_count(f.directory.string()) == mappings,
            "mmap failure leaked resources");
  }
}
#endif
}  // namespace

int main(int argc, char** argv) {
  struct rlimit limit;
  if (getrlimit(RLIMIT_NOFILE, &limit) != 0) return 2;
  limit.rlim_cur = 64;
  if (setrlimit(RLIMIT_NOFILE, &limit) != 0) return 2;
  try {
    Fixture fixture;
    std::string mode = argc > 1 ? argv[1] : "duplicates";
    if (mode == "duplicates") duplicates(fixture);
    else if (mode == "exhaustion") duplicates(fixture, true);
    else if (mode == "partial-failure") partial_failure(fixture);
    else if (mode == "descriptor-budget") descriptor_budget(fixture);
    else if (mode == "many-caches") many_caches(fixture);
    else if (mode == "point-mapping") point_mapping(fixture);
    else if (mode == "scan-mapping") scan_mapping(fixture);
#ifdef LSMG_CACHE_HAS_ENSURE_LOAD
    else if (mode == "ensure-load") ensure_load(fixture);
    else if (mode == "concurrent-load") concurrent_load(fixture);
    else if (mode == "mapping-failure") mapping_failure(fixture);
#endif
    else throw std::runtime_error("unknown test mode");
    std::cout << "[PASS] " << mode << " soft_limit=64" << std::endl;
    return 0;
  } catch (const std::exception& error) {
    std::cerr << "[FAIL] " << error.what() << std::endl;
    return 1;
  }
}
