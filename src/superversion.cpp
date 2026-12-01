#include "core/superversion.h"
#include "core/LargeMemTable.h"

namespace lsmgraph {

template<typename T>
inline void vectorDel(std::vector<T>& vec, T a) {
    auto it = std::find(vec.begin(), vec.end(), a);
    vec.erase(it);
}

VersionAndMemTable::~VersionAndMemTable(){
    // std::cout << "~VersionAndMemTable" << std::endl;
    current_->Unref();
    // 杩欓噷鏋愭瀯鏃舵墠閲婃斁memtable, 鍙兘瀵逛簬闀跨殑鏌ヨ浠诲姟鍙兘閫犳垚鍐欓樆濉烇紝鍥犱负涓嶈兘鍙婃椂閲婃斁
    for (auto tb : menTables) {
        tb->Unref();
    }
    for (auto tb : largeMemTables) {
        tb->Unref();
    }
}
void VersionAndMemTable::set_vs(Version* current) {
    current->Ref();
    current_ = current;
}
void VersionAndMemTable::batch_insert_tb (std::vector<MemTable*>& _menTables) {
    for (auto tb : _menTables) {
        tb->Ref();
        menTables.push_back(tb);
    }
}
void VersionAndMemTable::insert_tb(MemTable* tb) {
    tb->Ref();
    menTables.push_back(tb);
}
void VersionAndMemTable::remove_tb(MemTable* tb) {
    vectorDel<MemTable*>(menTables, tb);
    tb->Unref();
}

// ========== 澶у害鐐筂emTable鐗堟湰绠＄悊鏂规硶 ==========
void VersionAndMemTable::batch_insert_large_tb (std::vector<LargeMemTable*>& _largeMemTables) {
    for (auto tb : _largeMemTables) {
        tb->Ref();
        largeMemTables.push_back(tb);
    }
}

void VersionAndMemTable::insert_large_tb(LargeMemTable* tb) {
    tb->Ref();
    largeMemTables.push_back(tb);
}

void VersionAndMemTable::remove_large_tb(LargeMemTable* tb) {
    auto it = std::find(largeMemTables.begin(), largeMemTables.end(), tb);
    if (it != largeMemTables.end()) {
        largeMemTables.erase(it);
    }
    tb->Unref();
}

}  // namespace lsmgraph
