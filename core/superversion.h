#pragma once
#define VM_RW_LOCK
#include <mutex>
#include <vector>
#include <atomic>
#include <set>
#include <assert.h>
#include <algorithm>
#include "core/MemTable.h"
#include "core/commonfunc.h"



namespace lsmgraph {

class MemTable;
class LargeMemTable;

struct VersionAndMemTable {
    std::vector<MemTable*> menTables;
    std::vector<LargeMemTable*> largeMemTables;  // 大度点MemTable列表
    Version* current_;
    ~VersionAndMemTable();
    void set_vs(Version* current);
    void batch_insert_tb (std::vector<MemTable*>& _menTables);
    void batch_insert_large_tb (std::vector<LargeMemTable*>& _largeMemTables);
    void insert_tb(MemTable* tb);
    void insert_large_tb(LargeMemTable* tb);
    void remove_tb(MemTable* tb);
    void remove_large_tb(LargeMemTable* tb);
};

struct SuperVersion {
    std::shared_ptr<VersionAndMemTable> version_memtable;
#ifdef VM_RW_LOCK
    std::shared_mutex vm_rw_mtx;
#endif
    MulLevelIndex findex;

    SuperVersion(): version_memtable(nullptr) {}
    ~SuperVersion() {}

    Version* get_version() {
        return version_memtable->current_;
    }

    std::vector<MemTable*>& get_memtable() {
        return version_memtable->menTables;
    }

    // 获取大度点MemTable列表
    std::vector<LargeMemTable*>& get_large_memtable() {
        return version_memtable->largeMemTables;
    }
};

}