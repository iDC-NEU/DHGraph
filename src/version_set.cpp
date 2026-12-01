#include "core/version_set.h"
#include "core/commonfunc.h"

namespace lsmgraph {

// Version
void Version::Ref() {
    refs_.fetch_add(1);
}

void Version::Unref() {
    assert(this != &belong_vset_->dummy_versions_);
    assert(refs_ >= 1);
    // lock order: version lock -> VersionSet lock
    int32_t previous_refs = refs_.fetch_sub(1);
    assert(previous_refs >= 1);
    if (previous_refs > 1) {
        // std::cout << "   return. previous_refs="
        //           << previous_refs << std::endl;
        return;
    }
    for(auto meta: l0_filemetas_) {
        meta->Unref();
    }

  #ifdef MULTI_LEVEL_VERSION
    for (auto meta : down_level_filemetas_) {
      meta->Unref();
    }
  #endif

    // std::cout << " DeleteVersion..." << std::endl;
    belong_vset_->DeleteVersion(this);
    delete this;
}

Status Version::GetEdge(VertexId_t src, VertexId_t dst, std::string* property) {
    Status rs;
    std::cout << "ToDo...." << std::endl;
    // 即在belong_vset_中传入需要的内容

    // for (auto it = l0_filemetas_.begin(); it != l0_filemetas_.end(); ++it) {
    //     if(src <= ((*it)->header).maxKey && src >= ((*it)->header).minKey) {
    //         rs = (*it)->find_edge(src, dst, property);
    //         if (rs == Status::kNotFound) { // not found in the edge list of this file
    //             continue;
    //         } else {
    //             return rs;
    //         }
    //     }
    // }
}

std::vector<SSTableCache*>* Version::GetLevel0Files() {
    return &l0_filemetas_;
}

void Version::PrintFilesMetaInfo() {
    std::cout << " file_num=" << l0_filemetas_.size()
              << std::endl;
    for (auto it : l0_filemetas_) {
        std::cout << " fid=" << it->header.timeStamp
                  << " min_key=" << it->header.minKey
                  << " max_key=" << it->header.maxKey
                  << " ref=" << it->Getref()
                  << std::endl;
    }
  #ifdef MULTI_LEVEL_VERSION
    std::cout << "down level version\n";
    std::cout << " file_num=" << down_level_filemetas_.size()
              << std::endl;
    for (auto it : down_level_filemetas_) {
      std::cout << " fid=" << it->header.timeStamp
                << " min_key=" << it->header.minKey
                << " max_key=" << it->header.maxKey
                << " ref=" << it->Getref()
                << std::endl;
    }
  #endif

}


// VersionSet
VersionSet::VersionSet(std::mutex& version_mu)
                            : dummy_versions_(this),
                              current_(nullptr),
                              version_mu_(version_mu) {
    AppendVersion(new Version(this));
}

VersionSet::~VersionSet() {
    std::cout << "~VersionSet" << std::endl;
    current_->Unref();
    assert(dummy_versions_.next_ == &dummy_versions_);  // List must be empty
}

Version* VersionSet::GetCurrent() {
    return current_;
}

// 是否可以参考并发skiplist进行无锁插入？
void VersionSet::AppendVersion(Version *v) {
    // std::cout << " AppendVersion..." << std::endl;

    // if (current_ != nullptr) {
    //     std::cout << "\n old_version:" << std::endl;
    //     current_->PrintFilesMetaInfo();
    // }

    assert(v->refs_ == 0);
    assert(v != current_);
    if (current_ != nullptr) {
        current_->Unref();
    }
    current_ = v;
    v->Ref();

    // Append to linked list
    mu_.lock();
    v->next_ = dummy_versions_.next_;
    dummy_versions_.next_->prev_ = v;
    dummy_versions_.next_ = v;
    v->prev_ = &dummy_versions_;
    mu_.unlock();

    // std::cout << "\n now_version:" << std::endl;
    // current_->PrintFilesMetaInfo();
}

void VersionSet::DeleteVersion(Version *v) {
    mu_.lock();
    v->prev_->next_ = v->next_;
    v->next_->prev_ = v->prev_;
    mu_.unlock();
}

void VersionSet::VersionLock() {
    version_mu_.lock();
}

void VersionSet::VersionUnLock() {
    version_mu_.unlock();
}

bool VersionSet::LogAndApply(VersionEdit& version_edit, Version *v) {
    // Version* v = new Version(this);

    // version_mu_.lock();

    // ToDo: 下面其实应该可以分为两段，
    // 第一段可以运行其他线程的读，
    // 第二段其他线程不能读不能写
    // 可以通过如下方法实现:
    //   1.上锁，获取old_curr_version;
    //   2.释放锁，基于old_curr_version构建 v
    //   3.构建完，再次上锁，如果最新的curr_version==old_curr_versio
    //     则用v更新curr_version, 否则意味着v使用的old_curr_version
    //     已经过时，需要重新执行步骤1.
    int reserve_size = current_->l0_filemetas_.size()
                     + version_edit.new_files_.size()
                     - version_edit.deleted_files_.size();
    if (reserve_size > 0) {
        v->l0_filemetas_.reserve(reserve_size);
    }

    for (auto filemeta : current_->l0_filemetas_) {
        if (version_edit.deleted_files_.count(
            filemeta->header.timeStamp) == 0) {
          filemeta->Ref();
          v->l0_filemetas_.push_back(filemeta);
        }
    }

  #ifdef MULTI_LEVEL_VERSION
    for (auto filemeta : current_->down_level_filemetas_) {
      if (version_edit.deleted_files_.count(filemeta->header.timeStamp) == 0) {
        filemeta->Ref();
        v->down_level_filemetas_.push_back(filemeta);
      }
    }
  #endif


    for (auto filemeta : version_edit.new_files_) {
        if (version_edit.deleted_files_.count(
            filemeta->header.timeStamp) == 0) {
          filemeta->Ref();
          v->l0_filemetas_.push_back(filemeta);
        }
    }

  #ifdef MULTI_LEVEL_VERSION
    for (auto filemeta : version_edit.down_level_new_files_) {
      if (version_edit.deleted_files_.count(
              filemeta->header.timeStamp) == 0) {
        filemeta->Ref();
        v->down_level_filemetas_.push_back(filemeta);
      }
    }
  #endif

    if (v->l0_filemetas_.size() > 1) {
        std::sort(v->l0_filemetas_.begin(), v->l0_filemetas_.end(),
                cacheTimeCompare);
    }

    AppendVersion(v); // 切换新版本 (current_ --> v)
    version_edit.Clear();

    // version_mu_.unlock();

    return true;
}


} // lsmgraph


