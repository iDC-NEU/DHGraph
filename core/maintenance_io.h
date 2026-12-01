#pragma once

#include <array>
#include <atomic>
#include <cstdint>
#include <exception>
#include <string>
#include <unordered_set>
#include <sys/stat.h>
#include "core/DataStructs.h"

namespace lsmgraph {

struct MaintenanceIOStats {
    uint64_t read_bytes = 0;
    uint64_t write_bytes = 0;
    uint64_t count = 0;
};

// Logical file I/O, not physical device I/O. These counters live for one store
// instance, include replaced files, and are updated only at file/job boundaries.
struct MaintenanceIOCounter {
    std::atomic<uint64_t> read_bytes{0}, write_bytes{0}, count{0};
    void AddWrite(uint64_t bytes) {
        write_bytes.fetch_add(bytes, std::memory_order_relaxed);
    }
    void Complete(uint64_t read = 0, uint64_t written = 0) {
        read_bytes.fetch_add(read, std::memory_order_relaxed);
        write_bytes.fetch_add(written, std::memory_order_relaxed);
        count.fetch_add(1, std::memory_order_relaxed);
    }
    MaintenanceIOStats Snapshot() const {
        return {read_bytes.load(std::memory_order_relaxed),
                write_bytes.load(std::memory_order_relaxed),
                count.load(std::memory_order_relaxed)};
    }
};

struct MaintenanceIOCounters {
    MaintenanceIOCounter memtable_l0;
    std::array<MaintenanceIOCounter, MAX_LEVEL> leveled;
    MaintenanceIOCounter bucket_flush, bucket_compaction, whole_file_compaction;
};

inline uint64_t SSTPairBytes(const std::string& path) {
    struct stat st;
    uint64_t bytes = stat(path.c_str(), &st) == 0 ? st.st_size : 0;
    if (stat((path + "_p").c_str(), &st) == 0) bytes += st.st_size;
    return bytes;
}

// Writers account output files independently; a job accounts its captured
// input files once, including when it is split across worker threads.
class MaintenanceIOJob {
public:
    MaintenanceIOJob(MaintenanceIOCounter* counter, uint64_t read)
        : counter_(counter), read_(read), exceptions_(std::uncaught_exceptions()) {}
    void AddInput(const std::string& path) {
        if (counter_ && inputs_.insert(path).second) read_ += SSTPairBytes(path);
    }
    // A borrowed upper-level copy reads one vertex's slice, not the whole file.
    void AddRange(uint64_t bytes) {
        if (counter_) read_ += bytes;
    }
    ~MaintenanceIOJob() {
        if (counter_ && std::uncaught_exceptions() == exceptions_)
            counter_->Complete(read_);
    }
private:
    MaintenanceIOCounter* counter_;
    uint64_t read_;
    int exceptions_;
    std::unordered_set<std::string> inputs_;
};

} // namespace lsmgraph
