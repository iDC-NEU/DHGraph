#ifndef DATASTRUCTS_H
#define DATASTRUCTS_H

#include <unistd.h>
#include <atomic>
#include <string>
#include <sys/mman.h>
#include <fcntl.h>
#include <csignal>
#include <vector>
#include "core/diagnostic_memory.h"
#include <queue>
#include <array>
#include "core/graph/edge.h"
#include "util/ConcurrentHashMap.h"
#include "util/ConcurrentUnorderedMap.h"

#define likely(x) __builtin_expect(!!(x), 1)       
#define unlikely(x) __builtin_expect(!!(x), 0)
#define LEVEL_NUM_MASK 0xE000000000000000
#define INDEX_MASK 0x1FFFFFFFFFFFFFFF

namespace lsmgraph {

// const uint32_t INVALID_OFFSET = -1;
// const int MAX_LEVEL = 3;  // inclue level 0
// const size_t LEVEL_INDEX_SIZE = (MAX_LEVEL - 1);
#define MAX_LEVEL 5  // level-4: file_num=20000 capcity= 1388.875 G
#define LEVEL_INDEX_SIZE (MAX_LEVEL - 1)
#define INVALID_OFFSET 0xFFFFFFFF
#define MMAP_INITIAL_SIZE (1ul << 20)
#define MMAP_CHUNK_SIZE (1ul << 29)

// #define MMAP_MLOCK   // 将mmap的内容常驻内存
// #define MEM_MALLOC   // 从内存申请，不使用mmap

/* ---- way0: ------ */
// 内存level-index array

/* ---- way1: 将 level_index 映射成mmap文件: MulLevelIndexSharedArray------ */
// #define FULL_FILE_INDEX   // 完全从文件中读取 (默认关闭)
// #define MMAP_LEVEL_INDEX  // 打开表示从mmap数组读,关闭表示以从内存数据读

/* ---- way2: 不同大小的index放到不同mmap文件: MulLevelIndexArrayWrapper ------ */
#define MMAP_DIFF_SIZE_LEVEL_INDEX

/* ---- way3: use cold/hot index ------ */   
#define INDEX_MAP_TYPE 1  // 0: array, 1: hashmap, 2: unordermap
#define COLD_LEVEL_NUM 2  // 放在磁盘上的层数
#define HOT_LEVEL_NUM 4   // 放在内存中的层数
// #define MMAP_HOT // hot-index采用mmap还是内存, 定义则表示使用mmap (默认关闭)
// ----
// #define MMAP_COLD_HOT_LEVEL_INDEX


    struct Header {
      uint64_t timeStamp;  // file id
      uint64_t size;       // edge num
      uint64_t index_size; // src  num
      uint64_t minKey, maxKey;

      Header() : timeStamp(0), size(0), index_size(0), minKey(0), maxKey(0) {}
    };

    struct __attribute__ ((__packed__)) Index {
      VertexId_t key;
      EdgeOffset_t offset;

      Index(uint64_t k = 0, uint32_t o = 0) : key(k), offset(o) {}
    };

    struct __attribute__ ((__packed__)) File_Index {
      uint32_t fileID; // 前4bit为levelID
      uint32_t offset;
      uint32_t next_offset;

      File_Index(uint32_t _fileID = 0,
                 EdgeOffset_t _offset = 0,
                 EdgeOffset_t _next_offset = 0)
              : fileID(_fileID), offset(_offset), next_offset(_next_offset) {}
    };

    struct Range {
      uint64_t min, max;

      Range(const uint64_t &i, const uint64_t &a) : min(i), max(a) {}
    };

    class LevelIndex {
    public:
      LevelIndex() : fileID(INVALID_File_ID),
                     offset(INVALID_OFFSET),
                     next_offset(INVALID_OFFSET) {}

      LevelIndex(uint32_t _fid,
                 uint32_t _offset,
                 uint32_t _next_offset) : fileID(_fid),
                                          offset(_offset),
                                          next_offset(_next_offset) {}

      void init() {
        fileID = INVALID_File_ID;
        offset = INVALID_OFFSET;
        next_offset = INVALID_OFFSET;
      }

      void set_fileID(uint32_t fid) {
        this->fileID = fid;
      }

      uint32_t get_fileID() const {
        return this->fileID;
      }

      void set_offset(uint32_t offset) {
        this->offset = offset;
      }

      uint32_t get_offset() const {
        return this->offset;
      }

      void set_next_offset(uint32_t next_offset) {
        this->next_offset = next_offset;
      }

      uint32_t get_next_offset() const {
        return this->next_offset;
      }

    private:
      uint32_t fileID = INVALID_File_ID; // levelid从数组下标推断
      uint32_t offset = INVALID_OFFSET;
      uint32_t next_offset = INVALID_OFFSET;
    };

    class MulLevelIndex_old {
    public:
      void init() {
        min_level_0_fid = 0;
        for (int i = 0; i < LEVEL_INDEX_SIZE; i++) {
          fileID[i] = INVALID_File_ID;
          offset[i] = INVALID_OFFSET;
          next_offset[i] = INVALID_OFFSET;
        }
      }

      void set_min_level_0_fid(FileId_t fid) {
        min_level_0_fid = fid;
      }

      FileId_t get_min_level_0_fid() {
        return min_level_0_fid;
      }

      void set_fileID(int level, FileId_t fid) {
        this->fileID[level] = fid;
      }

      FileId_t get_fileID(int level) const {
        return this->fileID[level];
      }

      void set_offset(int level, uint32_t offset) {
        this->offset[level] = offset;
      }

      uint32_t get_offset(int level) const {
        return this->offset[level];
      }

      void set_next_offset(int level, uint32_t next_offset) {
        this->next_offset[level] = next_offset;
      }

      uint32_t get_next_offset(int level) const {
        return this->next_offset[level];
      }

      // debug
      void print() {
        for (int i = 0; i < LEVEL_INDEX_SIZE; i++) {
          std::cout << " i=" << i
                    << " fid=" << get_fileID(i)
                    << " offset=" << get_offset(i)
                    << " next_offset=" << get_next_offset(i)
                    << std::endl;
        }
      }

    private:
      FileId_t min_level_0_fid = 0;       // minimum fid for readability
      FileId_t fileID[LEVEL_INDEX_SIZE];  // levelid从数组下标推断
      uint32_t offset[LEVEL_INDEX_SIZE];
      uint32_t next_offset[LEVEL_INDEX_SIZE];
    };

#ifdef OPT_MERGE_MULTI_LEVEL
    static const uint32_t COPY_FLAG_MASK = 0x80000000; // Highest bit set
    static const uint32_t FID_MASK = 0x7FFFFFFF; // All bits except the highest
#endif

    class MulLevelIndex {
    public:
      friend class MulLevelIndexWithDiffSize;

      struct LevelData {
        FileId_t fileID = INVALID_File_ID;
        uint32_t offset = INVALID_OFFSET;
        uint32_t next_offset = INVALID_OFFSET;
      };

      void init() {
        min_level_0_fid = 0;
        for (int i = 0; i < LEVEL_INDEX_SIZE; i++) {
          set_fileID(i, INVALID_File_ID);
#ifdef OPT_MERGE_MULTI_LEVEL
          setCopyFlag(i, INVALID_OFFSET);
#endif
          levels[i].offset = INVALID_OFFSET;
          levels[i].next_offset = INVALID_OFFSET;
        }
      }

      void set_level_data(int level, FileId_t fid,
                          uint32_t offset, uint32_t next_offset) {
        levels[level].fileID = fid;
        levels[level].offset = offset;
        levels[level].next_offset = next_offset;
      }

      const LevelData &get_level_data(int level) const {
        return levels[level];
      }

      const LevelData *get_level_data_ptr(int level) const {
        return levels;
      }

      void set_min_level_0_fid(FileId_t fid) {
        min_level_0_fid = fid;
      }

      const FileId_t get_min_level_0_fid() const {
        return min_level_0_fid;
      }

#ifdef OPT_MERGE_MULTI_LEVEL
      void set_fileID(int level, FileId_t fid) {
          // Clear the lower 31 bits and then set the value
          levels[level].fileID = (levels[level].fileID & COPY_FLAG_MASK) | (fid & FID_MASK);
      }

      const FileId_t get_fileID(int level) const {
          return levels[level].fileID & FID_MASK;
      }

      // Set the copy flag
      void setCopyFlag(int level, bool value) {
          if (value) {
              levels[level].fileID |= COPY_FLAG_MASK; // Set the highest bit
          } else {
              levels[level].fileID &= FID_MASK; // Clear the highest bit
          }
      }

      // Get the copy flag
      bool getCopyFlag(int level) const {
          return (levels[level].fileID & COPY_FLAG_MASK) != 0;
      }

      bool readable(int level) const {
        return !getCopyFlag(level) && get_fileID(level) != INVALID_File_ID;
      }

#else

      void set_fileID(int level, FileId_t fid) {
        levels[level].fileID = fid;
      }

      const FileId_t get_fileID(int level) const {
        return levels[level].fileID;
      }

      bool readable(int level) const {
        return get_fileID(level) != INVALID_File_ID;
      }

#endif

      void set_offset(int level, uint32_t offset) {
        levels[level].offset = offset;
      }

      const uint32_t get_offset(int level) const {
        return levels[level].offset;
      }

      void set_next_offset(int level, uint32_t next_offset) {
        levels[level].next_offset = next_offset;
      }

      const uint32_t get_next_offset(int level) const {
        return levels[level].next_offset;
      }

      void copy_from_ptr(MulLevelIndex *ptr, int level = LEVEL_INDEX_SIZE) {
        memcpy(this, ptr,
               sizeof(FileId_t)
               + level * sizeof(MulLevelIndex::LevelData));
      }

      void copy_from_obj(MulLevelIndex &obj, int level = LEVEL_INDEX_SIZE) {
        set_min_level_0_fid(obj.get_min_level_0_fid());
        memcpy(this,
               obj.get_level_data_ptr(0),
               level * sizeof(MulLevelIndex::LevelData));
      }

#if defined(MMAP_DIFF_SIZE_LEVEL_INDEX) || defined(MMAP_COLD_HOT_LEVEL_INDEX)
      void set_level_num(int _level_num) {
        level_num = _level_num;
      }

      int get_level_num() {
        return level_num;
      }
#endif

      // debug
      void print() const {
        for (int i = 0; i < LEVEL_INDEX_SIZE; i++) {
          std::cout << " i=" << i
                    //   << " min_level_0_fid=" << get_min_level_0_fid()
                    #ifdef OPT_MERGE_MULTI_LEVEL
                    << " getCopyFlag=" << getCopyFlag(i)
                    #endif
                    << " fid=" << get_fileID(i)
                    << " offset=" << get_level_data(i).offset
                    << " next_offset=" << get_level_data(i).next_offset
                    << std::endl;
        }
      }

    private:
      int *level_fd;  // TODO: 这个没有用到！！！
      LevelData levels[LEVEL_INDEX_SIZE];
      uint32_t min_level_0_fid = 0; // minimum fid for readability
#if defined(MMAP_DIFF_SIZE_LEVEL_INDEX) || defined(MMAP_COLD_HOT_LEVEL_INDEX) 
      int level_num = 0;
#endif
    };

    static_assert(std::is_same<FileId_t, uint32_t>::value,
                  "FileId_t must be a uint32_t");
    static_assert(sizeof(MulLevelIndex) == 64, 
                  "MulLevelIndex size exceeds the expected limit!");


    /// @brief way1: 一种Level-index的n层固定大小数组实现的level-index
    /// @details n个顶点级别的数组，每个数组存储n层的索引
    class MulLevelIndexSharedArray {
    private:

      struct MulLevelIndexArray {
        uint64_t vertex_num_;
        MulLevelIndex *data_;
        int fd_;
        std::mutex mutex;
        std::string db_dir_;

        // MulLevelIndexArray() : vertex_num_(0), data_(nullptr), fd_(-1), mutex() {}

        MulLevelIndexArray(const std::string &db_dir, uint64_t vertex_num) 
            : vertex_num_(vertex_num), 
              data_(nullptr), 
              fd_(-1), mutex() {

          db_dir_ = db_dir + "/multi-level";
          size_t capacity = vertex_num_ * sizeof(MulLevelIndex);

          printf(" multi-level index path=%s vertex_num=%ld\n", 
                 (db_dir + "/multi-level").c_str(), vertex_num);

#ifdef MEM_MALLOC
          data_ = new MulLevelIndex[vertex_num_];
#else
          fd_ = open((db_dir + "/multi-level").c_str(), O_RDWR | O_CREAT, 0666);
          if (fd_ == -1) {
            perror("Open: ");
            throw std::runtime_error("Unable to open file");
          }

          lseek(fd_, 0, SEEK_SET);
          if (ftruncate(fd_, capacity) == -1) {
            close(fd_);
            perror("Adjust mmap file error: ");
            throw std::runtime_error("Error adjusting file size");
          }

          
          // 参数:
          //   MAP_SHARED
          data_ = static_cast<MulLevelIndex *>(mmap(nullptr, 
                                                    capacity,
                                                    PROT_READ | PROT_WRITE,
                                                    MAP_SHARED, fd_,
                                                    0));
          if (data_ == MAP_FAILED) {
            close(fd_);
            perror("mmap: ");
            throw std::runtime_error("Error mapping file to memory");
          }

#ifdef MMAP_MLOCK
          // 锁定内存区域
          if (mlock(data_, capacity) == -1) {
              perror("mlock");
              exit(0);
          }
#endif

          if (madvise(data_, capacity, MADV_WILLNEED) != 0)
                throw std::runtime_error("madvise block error.");
#endif
        }

        MulLevelIndexArray &operator=(const MulLevelIndexArray &rhs) = delete;

        MulLevelIndexArray &operator=(MulLevelIndexArray &&rhs) = delete;

        ~MulLevelIndexArray() {
#ifdef MEM_MALLOC
          delete[] data_;
#else
          if (data_ != nullptr) {
            msync(data_, vertex_num_ * sizeof(MulLevelIndex), MS_SYNC);
            munmap(data_, vertex_num_ * sizeof(MulLevelIndex));
          }
          if (fd_ != -1) {
            close(fd_);
          }
#endif
#ifdef MMAP_MLOCK
          printf("@mlock: open\n");
#endif
          printf("Size of MulLevelIndexSharedArray mmap: %lu MB\n", 
                 ((vertex_num_ * sizeof(MulLevelIndex)) >> 20));
        }

        void adjust_file_size(uint64_t new_size) {
          std::lock_guard<std::mutex> lock(mutex);
          if (new_size <= vertex_num_) {
            return ;
          }
          size_t length = vertex_num_ * sizeof(MulLevelIndex);
          size_t new_length = new_size * sizeof(MulLevelIndex);

          vertex_num_ = new_size;
#ifdef MEM_MALLOC
          MulLevelIndex* data_2_ = new MulLevelIndex[new_size];
          memcpy(data_2_, data_, length);
          delete[] data_;
          data_ = data_2_;
#else
          // lseek(fd_, 0, SEEK_SET);
          if (fd_ != -1 && 
              ftruncate(fd_, new_length) != 0) {
            close(fd_);
            perror("Adjust mmap file error: ");
            throw std::runtime_error("Error adjusting file size");
          }

#ifdef MMAP_MLOCK
          // 锁定内存区域
          if (munlock(data_, length) == -1) {
              perror("munlock");
              exit(0);
          }
#endif

          // 下面的应该不需要映射的，参考livegraph
          data_ = static_cast<MulLevelIndex *>(mmap(nullptr, new_length,
                                                    PROT_READ | PROT_WRITE,
                                                    MAP_SHARED, fd_,
                                                    0));
          if (data_ == MAP_FAILED) {
            close(fd_);
            perror("mmap: ");
            throw std::runtime_error("Error mapping file to memory");
          }
#ifdef MMAP_MLOCK
          // 锁定新扩展的内存区域
          if (mlock(data_, new_length) == -1) {
              perror("mlock");
              exit(0);
          }
#endif
#endif

          printf("Adjusting Level Index File Size to %lu MB\n", 
                 ((new_length) >> 20));
        }

        void copy_index_from_file(VertexId_t src, MulLevelIndex *index) {
          size_t index_offset = sizeof(MulLevelIndex) * src;
          // std::cout << " index_offset: " << index_offset 
          //           << std::endl;

          int fd = open(db_dir_.c_str(), O_RDONLY);
          if (fd == -1) {
            perror("open file: ");
            throw std::runtime_error(db_dir_);
          }

          ssize_t size = pread(fd, reinterpret_cast<char *>(index), sizeof(MulLevelIndex), index_offset);

          if (size <= 0) {
            close(fd_);
            perror("mmap: ");
            throw std::runtime_error("Error index.sieze <= 0");
          }

          close(fd);
        }

      };

      std::shared_ptr<MulLevelIndexArray> arr_ptr_;


    public:

      MulLevelIndexSharedArray() : arr_ptr_(nullptr) {}

      MulLevelIndexSharedArray(const std::string &db_dir, uint64_t vertex_num) :
              arr_ptr_(new MulLevelIndexArray(db_dir, vertex_num)) {}


      MulLevelIndex &operator[](size_t index) {
        if (unlikely(index >= arr_ptr_->vertex_num_)) {
          uint64_t file_size = ((index << 6) / MMAP_CHUNK_SIZE + 1) * MMAP_CHUNK_SIZE; // vertex_num << 6 = file size
          arr_ptr_->adjust_file_size(file_size >> 6); // file_size >> 6 = vertex_num
        }
        return arr_ptr_->data_[index];
      }

      // Re-hint the kernel to fault the mmap'd level-index pages back in (the
      // pages written during compaction may have been evicted under memory
      // pressure by the time the read phase starts; point queries do one
      // random 64B access into this region per query).
      void WarmupIndexPages() {
        if (arr_ptr_ == nullptr) return;
        size_t length = arr_ptr_->vertex_num_ * sizeof(MulLevelIndex);
        if (arr_ptr_->data_ != nullptr && arr_ptr_->data_ != MAP_FAILED &&
            length > 0) {
          madvise(arr_ptr_->data_, length, MADV_WILLNEED);
        }
      }

      void copy_index_from_file(VertexId_t src, MulLevelIndex *index) {
        arr_ptr_->copy_index_from_file(src, index);
      }


    };

    // 这是一个存储level_index的数据类，包含level_0_fid和level_data
    // 其中level_data存储了index的具体数据，index的size可以不同
    // level=i的数据存储在level=i
    class MulLevelIndexWithDiffSize {
      public:
        struct LevelData {
          FileId_t fileID = INVALID_File_ID;
          uint32_t offset = INVALID_OFFSET;      // 前3位表示level_id
          uint32_t next_offset = INVALID_OFFSET;
        };

        // MulLevelIndexWithDiffSize(int _level_num = 0) : 
        //   level_data(nullptr), 
        //   level_num(_level_num),
        //   min_level_0_fid(0){}

        MulLevelIndexWithDiffSize(char* ptr, int _level_num) : 
          level_data(reinterpret_cast<LevelData*>(ptr+sizeof(min_level_0_fid))), 
          level_num(_level_num),
          min_level_0_fid(*reinterpret_cast<uint32_t*>(ptr)){}

        void init() {
          min_level_0_fid = 0;
          level_num = 0;
          level_data = nullptr;
          // std::cout << "test" << std::endl;
        }

        void init(int level) {
          min_level_0_fid = 0;
          level_num = level;
          for (int i = 0; i < level_num; i++) {
            set_level_id(i, 0);
            set_fileID(i, INVALID_File_ID);
            set_offset(i, INVALID_OFFSET);
            set_next_offset(i, INVALID_OFFSET);
          }
          // std::cout << "init index level=" << level << std::endl;
        }

        void set_level_data(int i, int level_id, FileId_t fid,
                            uint32_t offset, uint32_t next_offset) {
          set_level_id(i, level_id);
          set_fileID(i, fid);
          set_offset(i, offset);
          set_next_offset(i, next_offset);
        }

        // LevelData内部数据进行了编码，不建议在外部使用
        LevelData *get_level_data_ptr(int i) const {
          return &level_data[i];
        }

        // // LevelData内部数据进行了编码，不建议在外部使用
        // const LevelData *get_level_data_ptr() const {
        //   return level_data;
        // }

        // 获得数组第i个元素存储的Level_id
        const uint32_t get_level_id(int i) const {
          return (level_data[i].offset >> 29) & 0x07;
        }

        void set_level_id(uint32_t i, uint32_t level_id) {
          assert(i < level_num);
          level_data[i].offset &= 0x1FFFFFFF;
          level_data[i].offset |= (level_id & 0x07) << 29;
        }

        const uint32_t get_min_level_0_fid() const {
          return min_level_0_fid;
        }

        void set_min_level_0_fid(uint32_t minLevel0Fid) {
          min_level_0_fid = minLevel0Fid;
        }

        const uint32_t get_offset(int i) const {
          return level_data[i].offset & 0x1FFFFFFF;
        }

        void set_offset(int i, uint32_t offset) {
          assert(i < level_num);
          level_data[i].offset &= 0xE0000000;
          level_data[i].offset |= offset & 0x1FFFFFFF;
        }

  #ifdef OPT_MERGE_MULTI_LEVEL
        void set_fileID(int i, FileId_t fid) {
            // Clear the lower 31 bits and then set the value
            level_data[i].fileID = (level_data[i].fileID & COPY_FLAG_MASK) | (fid & FID_MASK);
        }

        const FileId_t get_fileID(int level) const {
            return level_data[level].fileID & FID_MASK;
        }

        // Set the copy flag
        void setCopyFlag(int level, bool value) {
            if (value) {
                level_data[level].fileID |= COPY_FLAG_MASK; // Set the highest bit
            } else {
                level_data[level].fileID &= FID_MASK; // Clear the highest bit
            }
        }

        // Get the copy flag
        bool getCopyFlag(int level) const {
            return (level_data[level].fileID & COPY_FLAG_MASK) != 0;
        }

        bool readable(int level) const {
          return !getCopyFlag(level) && get_fileID(level) != INVALID_File_ID;
        }

  #else

        void set_fileID(int i, FileId_t fid) {
          assert(i < level_num);
          level_data[i].fileID = fid;
        }

        const FileId_t get_fileID(int level) const {
          return level_data[level].fileID;
        }

        bool readable(int level) const {
          return get_fileID(level) != INVALID_File_ID;
        }

  #endif

        void set_next_offset(int level, uint32_t next_offset) {
          level_data[level].next_offset = next_offset;
        }

        const uint32_t get_next_offset(int level) const {
          return level_data[level].next_offset;
        }

        void copy_to_old_index(MulLevelIndex& index_old) {
          index_old.min_level_0_fid = this->min_level_0_fid;
          // memcpy(&(index_old.levels), &level_data, sizeof(LevelData)*level_num);
          index_old.init();
          index_old.min_level_0_fid = min_level_0_fid;
#if defined(MMAP_DIFF_SIZE_LEVEL_INDEX) || defined(MMAP_COLD_HOT_LEVEL_INDEX)
          index_old.level_num = level_num;
#endif
          for (int i = 0; i < level_num; i++) {
            // Place each entry at its TRUE level slot (levels[level_id-1]),
            // mirroring the fixed-layout MulLevelIndex where slot i == level
            // i+1. Position-based placement is wrong: the variable-size store
            // keeps entries in allocation order, which can diverge from
            // level_id (e.g. a level-2 entry at position 0). With position
            // placement, every reader (find_edge_by_levelindex, compaction
            // skip checks, bottom-level pulls) treats a level-2 file as level
            // 1, makes wrong skip decisions, and can leave a level-index entry
            // pointing at a file consumed/deleted by compaction
            // ("No found sstdatacache").
            FileId_t efid = get_fileID(i);
            if (efid == INVALID_File_ID) {
              continue;
            }
            uint32_t lid = get_level_id(i);
            if (lid >= 1 && lid <= LEVEL_INDEX_SIZE) {
              index_old.set_level_data(lid - 1, efid, get_offset(i),
                                       get_next_offset(i));
            }
          }
        }

        static size_t get_element_size(int _level_num) {
          return sizeof(min_level_0_fid) 
                 + _level_num * sizeof(LevelData);
        }

        int get_level_num() {
          return level_num;
        }

        // debug
        void print() const {
          std::cout << "\n min_level_0_fid=" << get_min_level_0_fid() 
                    << " level_num=" << level_num
                    << std::endl;
          for (int i = 0; i < level_num; i++) {
            std::cout << " i=" << i
                      << " level_id=" << get_level_id(i)
                      #ifdef OPT_MERGE_MULTI_LEVEL
                      << " getCopyFlag=" << getCopyFlag(i)
                      #endif
                      << " fid=" << get_fileID(i)
                      << " offset=" << get_offset(i)
                      << " next_offset=" << get_next_offset(i)
                      << std::endl;
          }
        }

      private:
        // FileId_t min_level_0_fid = 0;       // minimum fid for readability
        // int *level_fd;
        uint32_t& min_level_0_fid;  // 前三位表示层数
        LevelData* level_data = nullptr;
        int level_num = 0;
    };


    /// @brief MMAP实现的数组
    /// @details 可以存储指定层数的level-index
    /// 通过优先队列回收废弃数组空间
    struct MulLevelIndexMMapArray {
      struct CompareVertexId {
        bool operator()(const VertexId_t a, const VertexId_t b) const {
          return a > b;  // 返回 a > b，实现最小元素优先
        }
      };

      VertexId_t vertex_sum_num_ = 0;
      VertexId_t vertex_use_num_ = 0;
      std::priority_queue<VertexId_t, std::vector<VertexId_t>, 
                          CompareVertexId> free_array_id_queue_;
      char *data_;
      int fd_;
      std::mutex mutex;
      int level_num_ = 0;
      int element_size_ = 0;

      int batch_size_ = 1280; //80;
      int add_each_time_ = 10; //10;

      // MulLevelIndexMMapArray() : vertex_num_(0), data_(nullptr), fd_(-1), mutex() {}

      MulLevelIndexMMapArray(const std::string &db_dir, VertexId_t vertex_num,
                          int level_num) 
                          : vertex_sum_num_(vertex_num), data_(nullptr), 
                            fd_(-1), level_num_(level_num), mutex() {
        element_size_ = MulLevelIndexWithDiffSize::get_element_size(level_num_);

        std::string file_name = db_dir 
                              + "/multi-level_" + std::to_string(level_num_);
        size_t capacity = vertex_sum_num_ * element_size_;

        printf("multi-level index file:\n \
                path=%s vertex_num=%ld capacit=%ld\n", 
                file_name.c_str(), vertex_sum_num_, capacity);

        std::cout << " sizeof(MulLevelIndexWithDiffSize)="
                  << element_size_ 
                  << " level_num=" << level_num_
                  << std::endl;
        ///-----------------------------------------------------------------
        // data_ = new char[capacity];
        ///---------------
        fd_ = open((file_name).c_str(), O_RDWR | O_CREAT, 0666);
        if (fd_ == -1) {
          perror("Open: ");
          throw std::runtime_error("Unable to open file");
        }
        lseek(fd_, 0, SEEK_SET);
        if (ftruncate(fd_, capacity) == -1) {
          close(fd_);
          perror("Adjust mmap file error: ");
          throw std::runtime_error("Error adjusting file size");
        }
        data_ = static_cast<char *>(mmap(nullptr, capacity,
                                                  PROT_READ | PROT_WRITE,
                                                  MAP_SHARED, fd_,
                                                  0));
        if (data_ == MAP_FAILED) {
          close(fd_);
          perror("mmap: ");
          throw std::runtime_error("Error mapping file to memory");
        }

        // 锁定内存区域
        // if (mlock(data_, capacity) == -1) {
        //     perror("mlock");
        //     exit(0);
        // }

        if (madvise(data_, capacity, MADV_WILLNEED) != 0)
              throw std::runtime_error("madvise block error.");
        ///-----------------------------------------------------------------

        for (int i = 0; i < vertex_sum_num_; ++i) {
          free_array_id_queue_.push(i);
        }
      }

      char* get_level_index_ptr_by_array_id(VertexId_t array_id) {
        return data_ + array_id * element_size_;
      }

      char* get_level_index_by_array_id(VertexId_t array_id) {
        return data_ + array_id * element_size_;
      }

      char* get_new_array_id_and_ptr(VertexId_t& array_id) {
        std::lock_guard<std::mutex> lock(mutex);
        if (free_array_id_queue_.empty()) {
          adjust_file_size();
        } 
        array_id = free_array_id_queue_.top();
        free_array_id_queue_.pop();
        vertex_use_num_++;
        return data_ + array_id * element_size_;
      }

      void get_batch_new_array_id_and_ptr(
          std::vector<std::pair<VertexId_t, char*>>& free_ids, int batch_size) {
        std::lock_guard<std::mutex> lock(mutex);
        while (free_array_id_queue_.size() < batch_size) {
          adjust_file_size();
        } 
        for (int i = 0; i < batch_size; ++i) {
          VertexId_t array_id = free_array_id_queue_.top();
          free_array_id_queue_.pop();
          vertex_use_num_++;
          free_ids.push_back(
              std::make_pair(array_id, data_ + array_id * element_size_));
        }
      }

      void recycle_array_id(VertexId_t array_id) {
        std::lock_guard<std::mutex> lock(mutex);
        free_array_id_queue_.push(array_id);
        vertex_use_num_--;
        // TODO: 当回收很多时，可以考虑触发一次收集并释放空间的操作

      }

      MulLevelIndexMMapArray &operator=(const MulLevelIndexMMapArray &rhs) = delete;

      MulLevelIndexMMapArray &operator=(MulLevelIndexMMapArray &&rhs) = delete;

      ~MulLevelIndexMMapArray() {
        // delete[] data_;
        if (data_ != nullptr) {
          msync(data_, vertex_sum_num_ * element_size_, MS_SYNC);
          munmap(data_, vertex_sum_num_ * element_size_);
        }
        if (fd_ != -1) {
          close(fd_);
        }
        printf("~Size of MulLevelIndexMMapArray: %lu MB \t", 
                ((vertex_sum_num_ * element_size_) >> 20));
        printf("Utilization: %ld/%ld=%.2f%%", vertex_use_num_, vertex_sum_num_,
                vertex_use_num_*1.0/vertex_sum_num_*100);
        printf("\tfree_id_num: %ld, mem=%ld(M)\n", free_array_id_queue_.size(), 
                  free_array_id_queue_.size() * sizeof(VertexId_t) /1024/1024);
      }

      void adjust_file_size() {
        // VertexId_t new_size = vertex_sum_num_ * 1.2;
        VertexId_t new_size = vertex_sum_num_ + batch_size_ * add_each_time_;
        size_t length = vertex_sum_num_ * element_size_;
        size_t new_length = new_size * element_size_;

        ///-------------------------------------------------------------------
        // char* data_2_ = new char[capacity];
        // memcpy(data_2_, data_, vertex_sum_num_ * element_size_);
        // delete[] data_;
        // data_ = data_2_;
        ///------------------------------
        if (fd_ != -1 && 
            ftruncate(fd_, new_length) != 0) {
          close(fd_);
          perror("Adjust mmap file error: ");
          throw std::runtime_error("Error adjusting file size");
        }

        // // 解除之前的锁定
        // if (munlock(data_, length) == -1) {
        //     perror("munlock");
        //     exit(0);
        // }

        // 下面的应该不需要映射的，参考livegraph
        data_ = static_cast<char *>(mmap(nullptr, new_length,
                                                  PROT_READ | PROT_WRITE,
                                                  MAP_SHARED, fd_,
                                                  0));
        // 重新映射文件
        //  ref: https://sites.uclouvain.be/SystInfo/usr/include/sys/mman.h.html
        // data_ = static_cast<char *>(mremap(data_, length, new_length, MREMAP_MAYMOVE));
        if (data_ == MAP_FAILED) {
          close(fd_);
          perror("mremap of mmap: ");
          throw std::runtime_error("Error mapping file to memory");
        }

        // // 锁定新扩展的内存区域
        // if (mlock(data_, new_length) == -1) {
        //     perror("mlock");
        //     exit(0);
        // }

        printf("Adjusting Level Index File Size to %lu MB\n", 
                ((new_length) >> 20));
        ///-------------------------------------------------------------------

        for (VertexId_t i = vertex_sum_num_; i < new_size; i++) {
          free_array_id_queue_.push(i);
        }
        vertex_sum_num_ = new_size;

        printf("Adjusting Level Index File Size to %lu MB of level_%d\n", 
                ((new_length) >> 20), level_num_);
      }

      size_t get_vertex_sum_num() const {
        return vertex_sum_num_;
      }

      size_t get_vertex_use_num() const {
        return vertex_use_num_;
      }
    };


    /// @brief way2: 一种Level-index的不同大小数组实现
    /// @details 每一层一种大小的数组，每个顶点的index通过一个顶点
    ///  即级别的数组进行索引，通过索引的前三位决定去那个大小的数组中去数据
    struct ReadIndexMetadataTrimResult {
      struct Component {
        size_t logical_elements = 0;
        size_t capacity_before_bytes = 0;
        size_t capacity_after_bytes = 0;
      };
      size_t capacity_before_bytes = 0;
      size_t capacity_after_bytes = 0;
      Component directory;
      std::array<Component, MAX_LEVEL - 1> free_queues{};
    };

    struct IndexSlotReorderResult {
      // Per layer count (index 0 = vertices on one level): slots moved and
      // the first new slot id.
      std::array<uint64_t, MAX_LEVEL - 1> moved{}, base{};
    };

    class MulLevelIndexArrayWrapper {
    private:
      struct MulLevelIndexArray;

      // struct MulLevelIndexArray2;

      size_t vertex_num_;
      std::vector<uint64_t> vid_to_array_index_;
      std::vector<std::shared_ptr<MulLevelIndexArray>> arr_ptrs_;
      
      struct MulLevelIndexArray {
        struct CompareVertexId {
          bool operator()(const VertexId_t a, const VertexId_t b) const {
            return a > b;  // 返回 a > b，实现最小元素优先
          }
        };

        VertexId_t vertex_sum_num_ = 0;
        VertexId_t vertex_use_num_ = 0;
        // Monotonic id source for lazy allocation (see get_new_array_id_and_ptr).
        // With a pre-filled free list, each level would hold vertex_num * 8B in
        // RAM just to remember "all ids are free" (~1.3GB for 41M vertices x 4
        // levels), which defeats the purpose of the variable-size level index.
        VertexId_t next_free_id_ = 0;
        struct FreeIdQueue : std::priority_queue<
            VertexId_t, std::vector<VertexId_t>, CompareVertexId> {
          const std::vector<VertexId_t>& storage() const { return this->c; }
          // vector relocation preserves the heap's element order and values.
          void TrimCapacity() { this->c.shrink_to_fit(); }
        };
        FreeIdQueue free_array_id_queue_;
        char *data_;
        int fd_;
        std::mutex mutex;
        int level_num_ = 0;
        int element_size_ = 0;

        // MulLevelIndexArray() : vertex_num_(0), data_(nullptr), fd_(-1), mutex() {}

        MulLevelIndexArray(const std::string &db_dir, VertexId_t vertex_num,
                           int level_num) 
                            : vertex_sum_num_(vertex_num), data_(nullptr), 
                              fd_(-1), level_num_(level_num), mutex() {
          element_size_ = MulLevelIndexWithDiffSize::get_element_size(level_num_);

          std::string file_name = db_dir 
                                + "/multi-level_" + std::to_string(level_num_);
          size_t capacity = vertex_sum_num_ * element_size_;

          printf("multi-level index file:\n \
                  path=%s vertex_num=%ld capacit=%ld\n", 
                  file_name.c_str(), vertex_sum_num_, capacity);

          std::cout << " sizeof(MulLevelIndexWithDiffSize)="
                    << element_size_ 
                    << " level_num=" << level_num_
                    << std::endl;
          ///-----------------------------------------------------------------
          // data_ = new char[capacity];
          ///---------------
          fd_ = open((file_name).c_str(), O_RDWR | O_CREAT, 0666);
          if (fd_ == -1) {
            perror("Open: ");
            throw std::runtime_error("Unable to open file");
          }
          lseek(fd_, 0, SEEK_SET);
          if (ftruncate(fd_, capacity) == -1) {
            close(fd_);
            perror("Adjust mmap file error: ");
            throw std::runtime_error("Error adjusting file size");
          }
          data_ = static_cast<char *>(mmap(nullptr, capacity,
                                                    PROT_READ | PROT_WRITE,
                                                    MAP_SHARED, fd_,
                                                    0));
          if (data_ == MAP_FAILED) {
            close(fd_);
            perror("mmap: ");
            throw std::runtime_error("Error mapping file to memory");
          }

          // 锁定内存区域
          // if (mlock(data_, capacity) == -1) {
          //     perror("mlock");
          //     exit(0);
          // }

          if (madvise(data_, capacity, MADV_WILLNEED) != 0)
                throw std::runtime_error("madvise block error.");
          ///-----------------------------------------------------------------

        }

        char* get_level_index_ptr_by_array_id(VertexId_t array_id) {
          return data_ + array_id * element_size_;
        }

        char* get_new_array_id_and_ptr(VertexId_t& array_id) {
          std::lock_guard<std::mutex> lock(mutex);
          if (!free_array_id_queue_.empty()) {
            // Reuse a recycled slot first (rare: compaction resizes entries).
            array_id = free_array_id_queue_.top();
            free_array_id_queue_.pop();
          } else {
            if (next_free_id_ >= vertex_sum_num_) {
              adjust_file_size();
            }
            array_id = next_free_id_++;
          }
          vertex_use_num_++;
          return data_ + array_id * element_size_;
        }

        void get_batch_new_array_id_and_ptr(
            std::vector<std::pair<VertexId_t, char*>>& free_ids, int batch_size) {
          std::lock_guard<std::mutex> lock(mutex);
          for (int i = 0; i < batch_size; ++i) {
            VertexId_t array_id;
            if (!free_array_id_queue_.empty()) {
              array_id = free_array_id_queue_.top();
              free_array_id_queue_.pop();
            } else {
              if (next_free_id_ >= vertex_sum_num_) {
                adjust_file_size();
              }
              array_id = next_free_id_++;
            }
            vertex_use_num_++;
            free_ids.push_back(
                std::make_pair(array_id, data_ + array_id * element_size_));
          }
        }

        void recycle_array_id(VertexId_t array_id) {
          std::lock_guard<std::mutex> lock(mutex);
          free_array_id_queue_.push(array_id);
          vertex_use_num_--;
          // TODO: 当回收很多时，可以考虑触发一次收集并释放空间的操作

        }

        MulLevelIndexArray &operator=(const MulLevelIndexArray &rhs) = delete;

        MulLevelIndexArray &operator=(MulLevelIndexArray &&rhs) = delete;

        ~MulLevelIndexArray() {
          // delete[] data_;
          if (data_ != nullptr) {
            msync(data_, vertex_sum_num_ * element_size_, MS_SYNC);
            munmap(data_, vertex_sum_num_ * element_size_);
          }
          if (fd_ != -1) {
            close(fd_);
          }
          printf("~Size of Level Index mmap: %lu MB \t", 
                  ((vertex_sum_num_ * element_size_) >> 20));
          printf("Utilization: %ld/%ld=%.2f%%", vertex_use_num_, vertex_sum_num_,
                  vertex_use_num_*1.0/vertex_sum_num_*100);
          printf("\tfree_id_num: %ld, mem=%ld(M)\n", free_array_id_queue_.size(), 
                   free_array_id_queue_.size() * sizeof(VertexId_t) /1024/1024);
        }

        void adjust_file_size() {
          // std::lock_guard<std::mutex> lock(mutex);
          VertexId_t new_size = vertex_sum_num_ * 1.2;
          size_t length = vertex_sum_num_ * element_size_;
          size_t new_length = new_size * element_size_;

          ///-------------------------------------------------------------------
          // char* data_2_ = new char[capacity];
          // memcpy(data_2_, data_, vertex_sum_num_ * element_size_);
          // delete[] data_;
          // data_ = data_2_;
          ///------------------------------
          if (fd_ != -1 && 
              ftruncate(fd_, new_length) != 0) {
            close(fd_);
            perror("Adjust mmap file error: ");
            throw std::runtime_error("Error adjusting file size");
          }

          // // 解除之前的锁定
          // if (munlock(data_, length) == -1) {
          //     perror("munlock");
          //     exit(0);
          // }

          // 下面的应该不需要映射的，参考livegraph
          data_ = static_cast<char *>(mmap(nullptr, new_length,
                                                    PROT_READ | PROT_WRITE,
                                                    MAP_SHARED, fd_,
                                                    0));
          // 重新映射文件
          //  ref: https://sites.uclouvain.be/SystInfo/usr/include/sys/mman.h.html
          // data_ = static_cast<char *>(mremap(data_, length, new_length, MREMAP_MAYMOVE));
          if (data_ == MAP_FAILED) {
            close(fd_);
            perror("mremap of mmap: ");
            throw std::runtime_error("Error mapping file to memory");
          }

          // // 锁定新扩展的内存区域
          // if (mlock(data_, new_length) == -1) {
          //     perror("mlock");
          //     exit(0);
          // }

          printf("Adjusting Level Index File Size to %lu MB\n", 
                 ((new_length) >> 20));
          ///-------------------------------------------------------------------

          // New ids beyond the old capacity are handed out by next_free_id_ on
          // demand; nothing is pre-pushed into the free list.
          vertex_sum_num_ = new_size;

          printf("Adjusting Level Index File Size to %lu MB of level_%d\n", 
                  ((new_length) >> 20), level_num_);
        }

        size_t get_vertex_sum_num() const {
          return vertex_sum_num_;
        }

        size_t get_vertex_use_num() const {
          return vertex_use_num_;
        }
      };

    public:
      MulLevelIndexArrayWrapper() {}

      MulLevelIndexArrayWrapper(const std::string &db_dir, 
                                      VertexId_t vertex_num) 
                  : vertex_num_(vertex_num) {
        vid_to_array_index_.resize(vertex_num, 0);

        for (int i = 0; i < MAX_LEVEL - 1; i++) {
          arr_ptrs_.emplace_back(
            std::shared_ptr<MulLevelIndexArray>(
              new MulLevelIndexArray(db_dir, vertex_num_, i+1))); // i=0, 表示levle_1
        }
      }

      // Re-hint the kernel to fault the mmap'd level-index pages back in
      // (same role as MulLevelIndexSharedArray::WarmupIndexPages).
      void WarmupIndexPages() {
        for (auto& arr : arr_ptrs_) {
          if (arr == nullptr || arr->data_ == nullptr ||
              arr->data_ == MAP_FAILED || arr->vertex_sum_num_ == 0) {
            continue;
          }
          madvise(arr->data_, arr->vertex_sum_num_ * arr->element_size_,
                  MADV_WILLNEED);
        }
      }

      // Optional terminal-boundary intervention. Does not change logical
      // sizes, heap order, array IDs, slot bytes, or any mmap. shrink_to_fit is
      // advisory; report actual capacity, including implementations that keep it.
      // Caller excludes all readers/writers/compaction while vectors relocate.
      ReadIndexMetadataTrimResult TrimReadIndexMetadata() {
        ReadIndexMetadataTrimResult result;
        result.directory.logical_elements = vid_to_array_index_.size();
        result.directory.capacity_before_bytes =
            vid_to_array_index_.capacity() * sizeof(uint64_t);
        vid_to_array_index_.shrink_to_fit();
        result.directory.capacity_after_bytes =
            vid_to_array_index_.capacity() * sizeof(uint64_t);
        result.capacity_before_bytes = result.directory.capacity_before_bytes;
        result.capacity_after_bytes = result.directory.capacity_after_bytes;
        for (size_t i = 0; i < arr_ptrs_.size(); ++i) {
          auto& arr = arr_ptrs_[i];
          std::lock_guard<std::mutex> lock(arr->mutex);
          auto& component = result.free_queues[i];
          component.logical_elements = arr->free_array_id_queue_.size();
          component.capacity_before_bytes =
              arr->free_array_id_queue_.storage().capacity() * sizeof(VertexId_t);
          arr->free_array_id_queue_.TrimCapacity();
          component.capacity_after_bytes =
              arr->free_array_id_queue_.storage().capacity() * sizeof(VertexId_t);
          result.capacity_before_bytes += component.capacity_before_bytes;
          result.capacity_after_bytes += component.capacity_after_bytes;
        }
        return result;
      }

      // Diagnostic only: caller excludes writers/compaction. No entry scan or
      // mapping change; bytes report reserved capacity, not resident memory.
      void DumpMemoryObjects(std::ostream& out) {
        out << "{\"object\":\"index_vid_directory\",\"address\":"
            << reinterpret_cast<uintptr_t>(vid_to_array_index_.data())
            << ",\"bytes\":" << vid_to_array_index_.capacity() * sizeof(uint64_t)
            << ",\"size\":" << vid_to_array_index_.size()
            << ",\"capacity\":" << vid_to_array_index_.capacity() << "}\n";
        for (auto& arr : arr_ptrs_) {
          std::lock_guard<std::mutex> lock(arr->mutex);
          out << "{\"object\":\"index_slots\",\"level_count\":" << arr->level_num_
              << ",\"address\":" << reinterpret_cast<uintptr_t>(arr->data_)
              << ",\"bytes\":" << arr->vertex_sum_num_ * arr->element_size_
              << ",\"fd\":" << arr->fd_
              << ",\"element_bytes\":" << arr->element_size_
              << ",\"capacity\":" << arr->vertex_sum_num_
              << ",\"used\":" << arr->vertex_use_num_
              << ",\"next_id\":" << arr->next_free_id_ << "}\n";
          const auto& free_ids = arr->free_array_id_queue_.storage();
          out << "{\"object\":\"index_recycled_ids\",\"level_count\":" << arr->level_num_
              << ",\"address\":" << reinterpret_cast<uintptr_t>(free_ids.data())
              << ",\"bytes\":" << free_ids.capacity() * sizeof(VertexId_t)
              << ",\"size\":" << free_ids.size()
              << ",\"capacity\":" << free_ids.capacity() << "}\n";
        }
      }

      void DiagnosticRanges(DiagnosticMemory& m) {
        m.Vector("index_directory",vid_to_array_index_);
        for (auto& arr : arr_ptrs_) {
          std::lock_guard<std::mutex> lock(arr->mutex);
          m.Vector("index_recycled",arr->free_array_id_queue_.storage());
          m.Range("index_slots",arr->data_,arr->vertex_sum_num_*arr->element_size_);
        }
      }

      // Diagnostic: give every vertex's slot a new position, in vertex-ID order,
      // after all slots handed out so far (in use, recycled, or reserved in a
      // writer's batch), so a scan in vertex order reads each slot array
      // sequentially. Entry bytes are copied unchanged; old slots go to the free
      // list. Caller excludes readers, writers and compaction.
      IndexSlotReorderResult ReorderSlotsByVertex() {
        IndexSlotReorderResult result;
        for (size_t l = 0; l < arr_ptrs_.size(); ++l) {
          auto& arr = arr_ptrs_[l];
          std::lock_guard<std::mutex> lock(arr->mutex);
          const int level_num = static_cast<int>(l) + 1;
          uint64_t count = 0;
          for (auto index : vid_to_array_index_)
            if (_get_level_num(index) == level_num) ++count;
          if (!count) continue;
          const VertexId_t base = arr->next_free_id_;
          while (arr->vertex_sum_num_ < base + count) arr->adjust_file_size();
          const size_t es = arr->element_size_;
          VertexId_t next = base;
          for (auto& index : vid_to_array_index_) {
            if (_get_level_num(index) != level_num) continue;
            const VertexId_t old_id = _get_array_id(index);
            memcpy(arr->data_ + next * es, arr->data_ + old_id * es, es);
            _set_array_id(index, next);
            arr->free_array_id_queue_.push(old_id);
            ++next;
          }
          arr->next_free_id_ = next;
          result.moved[l] = count;
          result.base[l] = base;
        }
        return result;
      }

      VertexId_t get_array_id_by_vid(VertexId_t v_id) {
        assert(v_id < vertex_num_);
        return _get_array_id(vid_to_array_index_[v_id]);
      }

      void init(VertexId_t vid) {
        if (vid >= vertex_num_) {
          vertex_num_ *= 1.2;
          vid_to_array_index_.resize(vertex_num_, 0);
        }
      }

      int _get_level_num(VertexId_t index) {
          return (index & LEVEL_NUM_MASK) >> 61;
      }

      void _set_level_num(VertexId_t& index, int level_num) {
          index &= INDEX_MASK; // 清除高三位
          index |= static_cast<VertexId_t>(level_num) << 61; // 设置新的高三位
      }

      // 从index 中获得 MulLevelIndexWithDiffSize数据 中的array_id
      VertexId_t _get_array_id(VertexId_t index) {
          return index & INDEX_MASK;
      }

      void _set_array_id(VertexId_t& index, VertexId_t new_index) {
          index &= LEVEL_NUM_MASK; // 清除低位
          index |= new_index; // 设置新的低位
      }

      void set_array_id_by_vid (VertexId_t v_id, VertexId_t array_id) {
        assert(v_id < vertex_num_);
        _set_array_id(vid_to_array_index_[v_id], array_id);
      }

      int get_level_num_by_vid (VertexId_t v_id) {
        assert(v_id < vertex_num_);
        return _get_level_num(vid_to_array_index_[v_id]);
      }

      void set_level_num_by_vid (VertexId_t v_id, int level_num) {
        assert(v_id < vertex_num_);
        _set_level_num(vid_to_array_index_[v_id], level_num);
      }

      // 注意: 只返回一个新的level_index,并为将其添加到vid_to_array_index_中进行索引
      // 需要调用者在填充内容后，调用设置函数，将其array_id加入vid_to_array_index_
      char* get_new_level_index_ptr_by_vid_and_level_num (VertexId_t v_id, 
                                                          int level_num,
                                                          VertexId_t& array_id) {
        if (MAX_LEVEL <= level_num || level_num == 0) {
          throw std::runtime_error("Error level_num="+std::to_string(level_num));
        }
        char* ptr = arr_ptrs_[level_num-1]->get_new_array_id_and_ptr(array_id);
        // std::cout << "---level=" << level_num 
        //           << " array_id=" << array_id
        //           << std::endl;
        return ptr;
      }

      // 批量获取
      void get_batch_new_level_index_ptr_by_level_num (
          std::vector<std::pair<VertexId_t, char*>>& free_ids, int level_num,
          int batch_size) {
        if (level_num <= 0) {
          throw std::runtime_error("Error level_num="+std::to_string(level_num));
        }
        // std::cout << "get_batch_new_level_index_ptr_by_level_num level_num=" << level_num
        //             << " batch_size=" << batch_size << std::endl;
        arr_ptrs_[level_num-1]->get_batch_new_array_id_and_ptr(free_ids, batch_size);
      }

      char* get_level_index_ptr_by_vid (VertexId_t v_id) {
        assert(v_id < vertex_num_);
        VertexId_t index = vid_to_array_index_[v_id];
        int level_num = _get_level_num(index);
        if (level_num == 0) {
          return nullptr;
        }
        VertexId_t array_id = _get_array_id(index);

        if (arr_ptrs_[level_num-1]->vertex_sum_num_ <= array_id) {
          printf("array_id: %lu, vertex_num: %lu, level_num=%d\n", 
                  array_id, arr_ptrs_[level_num-1]->vertex_sum_num_,
                  level_num);
          throw std::runtime_error("Index error.");
        }
        // std::cout << "vid=" << v_id 
        //           << ", level_num=" << level_num 
        //           << ", array_id=" << array_id 
        //           << std::endl;
        return arr_ptrs_[level_num-1]->get_level_index_ptr_by_array_id(array_id);
      }

      // Single-snapshot accessor: reads the vid -> (level_num, array_id)
      // mapping ONCE and returns both, so a reader can never observe a torn
      // pair when a concurrent compaction is republishing the entry. Without
      // this, get_level_num_by_vid() + get_level_index_ptr_by_vid() are two
      // independent loads: the second can dereference a recycled slot that now
      // belongs to another vertex, handing back a stale/deleted file id
      // ("No found sstdatacache"). Callers that also need the entry contents
      // must hold vertex_rwlocks_[vid].ReadLock() while copying.
      char* get_level_index_ptr_by_vid(VertexId_t v_id, int& level_num_out) {
        assert(v_id < vertex_num_);
        VertexId_t index = vid_to_array_index_[v_id];
        int level_num = _get_level_num(index);
        level_num_out = level_num;
        if (level_num == 0) {
          return nullptr;
        }
        VertexId_t array_id = _get_array_id(index);
        if (arr_ptrs_[level_num - 1]->vertex_sum_num_ <= array_id) {
          printf("array_id: %lu, vertex_num: %lu, level_num=%d\n",
                 array_id, arr_ptrs_[level_num - 1]->vertex_sum_num_,
                 level_num);
          throw std::runtime_error("Index error.");
        }
        return arr_ptrs_[level_num - 1]->get_level_index_ptr_by_array_id(array_id);
      }

      // Lightweight single-snapshot fid lookup: returns the file id of the
      // entry at 1-based `level`, or INVALID_File_ID. The compaction skip
      // checks only need one fid per vertex; materializing a full fixed
      // MulLevelIndex (init + copy) for every vertex in every merge is a
      // measurable write-path regression vs the fixed-layout reference access.
      FileId_t get_file_id_by_level(VertexId_t v_id, int level) {
        assert(v_id < vertex_num_);
        assert(level >= 1 && level <= LEVEL_INDEX_SIZE);
        VertexId_t index = vid_to_array_index_[v_id];
        int level_num = _get_level_num(index);
        if (level_num == 0) {
          return INVALID_File_ID;
        }
        VertexId_t array_id = _get_array_id(index);
        if (arr_ptrs_[level_num - 1]->vertex_sum_num_ <= array_id) {
          return INVALID_File_ID;
        }
        MulLevelIndexWithDiffSize li(
            arr_ptrs_[level_num - 1]->get_level_index_ptr_by_array_id(array_id),
            level_num);
        for (int i = 0; i < level_num; i++) {
          if (li.get_level_id(i) == (uint32_t)level) {
            return li.get_fileID(i);
          }
        }
        return INVALID_File_ID;
      }

      void recycle_array_id(VertexId_t v_id, int level_num) {
        assert(v_id < vertex_num_);
        assert(level_num > 0);
        VertexId_t index = vid_to_array_index_[v_id];
        VertexId_t array_id = _get_array_id(index);
        arr_ptrs_[level_num-1]->recycle_array_id(array_id);
        vid_to_array_index_[v_id] = 0;
      }

      void recycle_array_id_by_array_id(int level_num, VertexId_t array_id) {
        arr_ptrs_[level_num-1]->recycle_array_id(array_id);
      }

      ~MulLevelIndexArrayWrapper () {
        arr_ptrs_.clear();
        printf("~MulLevelIndexArrayWrapper\n");
      }

    };


    /// @brief way3: 一种Level-index的分层实现
    /// @details 采用分层设计，一个cold_level_index位与磁盘文件，一个hot_level常驻内存
    /// 通过一个bitmap/hashmap来定位
    /// TODO: 两种方法: 
    //    1.cold_level_index存储2两个level_index, hot_level存储4个
    //    2.cold_level_index存储2两个level_index, hot_level仅存储剩余的, 可以剩余hash
    //    map, 当然就不算hot/cold分离了
    class MulLevelIndexWrapper {
      private:
        struct Hot_index_array_wrapper;
        struct Cold_index_array_wrapper;

        #if INDEX_MAP_TYPE == 0
            std::vector<VertexId_t> vertex_to_hot_array_;
        #elif INDEX_MAP_TYPE == 1
            ConcurrentHashMap<VertexId_t, VertexId_t> vertex_to_hot_array_;
        #elif INDEX_MAP_TYPE == 2
            ConcurrentUnorderedMap<VertexId_t, VertexId_t> vertex_to_hot_array_;
        #else
            // error type
        #endif

        // Hot_index_array_wrapper* hot_index_array_wrapper_;
        // Cold_index_array_wrapper* cold_index_array_wrapper_;

#ifdef MMAP_HOT
        std::shared_ptr<MulLevelIndexMMapArray> hot_index_array_wrapper_;
#else
        std::shared_ptr<Hot_index_array_wrapper> hot_index_array_wrapper_;
#endif
        std::shared_ptr<Cold_index_array_wrapper> cold_index_array_wrapper_;


        /*
        // 期待常驻内存
        struct Hot_index_array_wrapper {
          struct CompareVertexId {
            bool operator()(const VertexId_t a, const VertexId_t b) const {
              return a > b;  // 返回 a > b，实现最小元素优先
            }
          };

          using Index_tmp = MulLevelIndex_old;

          std::vector<Index_tmp*> index_array_;
          VertexId_t vertex_sum_num_ = 0;
          VertexId_t vertex_use_num_ = 0;
          std::priority_queue<VertexId_t, std::vector<VertexId_t>, 
                              CompareVertexId> free_array_id_queue_;
          std::mutex mutex;
          int batch_size_ = 1280;
          int add_each_time_ = 10;
          int element_size_ = 0;

          Hot_index_array_wrapper(VertexId_t vertex_num) 
              : vertex_sum_num_(vertex_num), vertex_use_num_(0), 
                element_size_(sizeof(Index_tmp)) {

          }

          Index_tmp* get_level_index_by_array_id(VertexId_t array_id) {
            return &(index_array_[array_id/batch_size_][array_id%batch_size_]);
          }

          Index_tmp* get_new_array_id_and_ptr(VertexId_t& array_id) {
            std::lock_guard<std::mutex> lock(mutex);
            if (free_array_id_queue_.empty()) {
              adjust_file_size();
            } 
            array_id = free_array_id_queue_.top();
            free_array_id_queue_.pop();
            vertex_use_num_++;
            return &(index_array_[array_id/batch_size_][array_id%batch_size_]);
          }

          void get_batch_new_array_id_and_ptr(
              std::vector<std::pair<VertexId_t, Index_tmp*>>& free_ids, int batch_size) {
            std::lock_guard<std::mutex> lock(mutex);
            while (free_array_id_queue_.size() < batch_size) {
              adjust_file_size();
            } 
            for (int i = 0; i < batch_size; ++i) {
              VertexId_t array_id = free_array_id_queue_.top();
              free_array_id_queue_.pop();
              vertex_use_num_++;
              free_ids.push_back(
                std::make_pair(array_id, 
                  &(index_array_[array_id/batch_size_][array_id%batch_size_])));
            }
          }

          void recycle_array_id(VertexId_t array_id) {
            std::lock_guard<std::mutex> lock(mutex);
            free_array_id_queue_.push(array_id);
            vertex_use_num_--;
            // TODO: 当回收很多时，可以考虑触发一次收集并释放空间的操作
          }

          size_t get_vertex_sum_num() const {
            return vertex_sum_num_;
          }

          size_t get_vertex_use_num() const {
            return vertex_use_num_;
          }

          Hot_index_array_wrapper &operator=(const Hot_index_array_wrapper &rhs) = delete;

          Hot_index_array_wrapper &operator=(Hot_index_array_wrapper &&rhs) = delete;

          ~Hot_index_array_wrapper() {
            for (auto& index : index_array_) {
              delete index;
            }
            printf("~Size of Level Index mmap: %lu MB \t", 
                    ((vertex_sum_num_ * element_size_) >> 20));
            printf("Utilization: %ld/%ld=%.2f%%", vertex_use_num_, vertex_sum_num_,
                    vertex_use_num_*1.0/vertex_sum_num_*100);
            printf("\tfree_id_num: %ld, mem=%ld(M)\n", free_array_id_queue_.size(), 
                      free_array_id_queue_.size() * sizeof(VertexId_t) /1024/1024);
          }

          void adjust_file_size() {
            assert(batch_size_ > 0);
            VertexId_t new_size = vertex_sum_num_ + batch_size_ * add_each_time_;
            size_t length = vertex_sum_num_ * element_size_;
            size_t new_length = new_size * element_size_;

            for (int i = 0; i < add_each_time_; ++i) {
              Index_tmp* index = new Index_tmp[batch_size_];
              index_array_.push_back(index);
            }

            printf("Adjusting Level Index File Size to %lu MB\n", 
                    ((new_length) >> 20));

            for (VertexId_t i = vertex_sum_num_; i < new_size; i++) {
              free_array_id_queue_.push(i);
            }
            vertex_sum_num_ = new_size;

            printf("Adjusting Level Index File Size to %lu MB of level_%d\n", 
                    ((new_length) >> 20), level_num_);
          }

        };
        */

        // 期待常驻内存
        struct Hot_index_array_wrapper {
          struct CompareVertexId {
            bool operator()(const VertexId_t a, const VertexId_t b) const {
              return a > b;  // 返回 a > b，实现最小元素优先
            }
          };

          // using Index_tmp = MulLevelIndex_old;
          #define HOT_INDEX_SIZE 52  // 4(fid) + 4*12(level_data)

          std::vector<std::vector<char[HOT_INDEX_SIZE]>*> index_array_;
          VertexId_t vertex_sum_num_ = 0;
          VertexId_t vertex_use_num_ = 0;
          std::priority_queue<VertexId_t, std::vector<VertexId_t>, 
                              CompareVertexId> free_array_id_queue_;
          std::mutex mutex;
          int batch_size_ = 1280; //80;
          int add_each_time_ = 10; //10;
          int element_size_ = HOT_INDEX_SIZE;

          Hot_index_array_wrapper() : vertex_sum_num_(0), vertex_use_num_(0) {

          }

          char* get_level_index_by_array_id(VertexId_t array_id) {
            return (*(index_array_[array_id/batch_size_]))[array_id%batch_size_];
          }

          char* get_new_array_id_and_ptr(VertexId_t& array_id) {
            std::lock_guard<std::mutex> lock(mutex);
            if (free_array_id_queue_.empty()) {
              adjust_file_size();
            } 
            array_id = free_array_id_queue_.top();
            assert(array_id < vertex_sum_num_);
            // std::cout << "00+++++++ array_id=" << array_id
            //           << " free_array_id_queue_.size=" << free_array_id_queue_.size()
            //           << " vertex_sum=" << vertex_sum_num_
            //           << " vertex_use_num_=" << vertex_use_num_
            //           << std::endl;
            // if (array_id >= vertex_sum_num_) {
            //   perror("1array_id > vertex_sum_num_");
            //   printf("1array_id=%ld, vertex_sum_num=%ld\n", array_id, vertex_sum_num_);
            //   exit(0);
            // }
            free_array_id_queue_.pop();
            vertex_use_num_++;
            return (*(index_array_[array_id/batch_size_]))[array_id%batch_size_];
          }

          void get_batch_new_array_id_and_ptr(
              std::vector<std::pair<VertexId_t, char*>>& free_ids, int batch_size) {
            std::lock_guard<std::mutex> lock(mutex);
            while (free_array_id_queue_.size() < batch_size) {
              adjust_file_size();
            }
            for (int i = 0; i < batch_size; ++i) {
              VertexId_t array_id = free_array_id_queue_.top();
              free_array_id_queue_.pop();
              vertex_use_num_++;
              free_ids.push_back(
                std::make_pair(array_id, 
                (*(index_array_[array_id/batch_size_]))[array_id%batch_size_]));
            }
          }

          void recycle_array_id(VertexId_t array_id) {
            assert(array_id < vertex_sum_num_);
            // if (array_id >= vertex_sum_num_) {
            //   perror("2array_id > vertex_sum_num_");
            //   printf("2array_id=%ld, vertex_sum_num=%ld\n", array_id, vertex_sum_num_);
            //   exit(0);
            // }
            std::lock_guard<std::mutex> lock(mutex);
            free_array_id_queue_.push(array_id);
            vertex_use_num_--;
            // TODO: 当回收很多时，可以考虑触发一次收集并释放空间的操作
          }

          size_t get_vertex_sum_num() const {
            return vertex_sum_num_;
          }

          size_t get_vertex_use_num() const {
            return vertex_use_num_;
          }

          Hot_index_array_wrapper &operator=(const Hot_index_array_wrapper &rhs) = delete;

          Hot_index_array_wrapper &operator=(Hot_index_array_wrapper &&rhs) = delete;

          ~Hot_index_array_wrapper() {
            for (auto& index : index_array_) {
              delete index;
            }
            #ifdef HOT_LEVEL_NUM
              printf("HOT_LEVEL_NUM=%d\n", HOT_LEVEL_NUM);
            #endif
            printf("~Size of Hot Level Index mmap: %lu MB \t", 
                    ((vertex_sum_num_ * element_size_) >> 20));
            printf("Utilization: %ld/%ld=%.2f%%", vertex_use_num_, vertex_sum_num_,
                    vertex_use_num_*1.0/vertex_sum_num_*100);
            printf("\tfree_id_num: %ld, mem=%ld(M)\n", free_array_id_queue_.size(), 
                      free_array_id_queue_.size() * sizeof(VertexId_t) /1024/1024);
            printf("@Utilization: %ld/%ld=%.2f%%\n", vertex_use_num_, vertex_sum_num_,
                    vertex_use_num_*1.0/vertex_sum_num_*100);
          }

          void adjust_file_size() {
            assert(batch_size_ > 0);
            VertexId_t new_size = vertex_sum_num_ + batch_size_ * add_each_time_;
            // size_t length = vertex_sum_num_ * element_size_;
            size_t new_length = new_size * element_size_;

            for (int i = 0; i < add_each_time_; ++i) {
              std::vector<char[HOT_INDEX_SIZE]>* ptr 
                  = new std::vector<char[HOT_INDEX_SIZE]>(batch_size_);
              index_array_.push_back(ptr);
            }

            printf("Adjusting Level Index File Size to %lu MB, vertex_num=%lu\n", 
                    ((new_length) >> 20), new_size);

            for (VertexId_t i = vertex_sum_num_; i < new_size; i++) {
              free_array_id_queue_.push(i);
            }
            vertex_sum_num_ = new_size;

            printf("Adjusting Level Index File Size to %lu MB of level_hot\n", 
                    ((new_length) >> 20));
          }

        };

        // 映射到磁盘文件
        // vid == array_id
        struct Cold_index_array_wrapper {
          char *data_;
          int fd_;
          std::mutex mutex;
          int level_num_ = 0;
          int element_size_ = 0;
          size_t vertex_sum_num_ = 0;

          // MulLevelIndexArray() : vertex_num_(0), data_(nullptr), fd_(-1), mutex() {}

          Cold_index_array_wrapper(const std::string &db_dir, VertexId_t vertex_num,
                              int level_num) 
                              : vertex_sum_num_(vertex_num), data_(nullptr), 
                                fd_(-1), level_num_(level_num), mutex() {
            element_size_ = MulLevelIndexWithDiffSize::get_element_size(level_num_);

            std::string file_name = db_dir 
                                  + "/multi-level_" + std::to_string(level_num_);
            size_t capacity = vertex_sum_num_ * element_size_;

            printf(" Cold multi-level index file:\n \
                    path=%s vertex_num=%ld capacit=%ld\n", 
                    file_name.c_str(), vertex_sum_num_, capacity);

            std::cout << " sizeof(MulLevelIndexWithDiffSize)="
                      << element_size_ 
                      << " level_num=" << level_num_
                      << std::endl;

#ifdef MEM_MALLOC
            data_ = new char[capacity];
#else       
            ///-----------------------------------------------------------------
            // data_ = new char[capacity];
            ///---------------
            fd_ = open((file_name).c_str(), O_RDWR | O_CREAT, 0666);
            if (fd_ == -1) {
              perror("Open: ");
              throw std::runtime_error("Unable to open file");
            }
            lseek(fd_, 0, SEEK_SET);
            if (ftruncate(fd_, capacity) == -1) {
              close(fd_);
              perror("Adjust mmap file error: ");
              throw std::runtime_error("Error adjusting file size");
            }
            data_ = static_cast<char *>(mmap(nullptr, capacity,
                                                      PROT_READ | PROT_WRITE,
                                                      MAP_SHARED, fd_,
                                                      0));
            if (data_ == MAP_FAILED) {
              close(fd_);
              perror("mmap: ");
              throw std::runtime_error("Error mapping file to memory");
            }

#ifdef MMAP_MLOCK
            // 锁定内存区域
            if (mlock(data_, capacity) == -1) {
                perror("mlock");
                exit(0);
            }
#endif

            if (madvise(data_, capacity, MADV_WILLNEED) != 0)
                  throw std::runtime_error("madvise block error.");
#endif       
          }

          char* get_level_index_ptr_by_array_id(VertexId_t array_id) {
            if (array_id >= vertex_sum_num_) {
              std::lock_guard<std::mutex> lock(mutex);
              if (array_id >= vertex_sum_num_) {
                adjust_file_size();
              }
            }
            return data_ + array_id * element_size_;
          }

          Cold_index_array_wrapper &operator=(const Cold_index_array_wrapper &rhs) = delete;

          Cold_index_array_wrapper &operator=(Cold_index_array_wrapper &&rhs) = delete;

          ~Cold_index_array_wrapper() {
#ifdef MEM_MALLOC
          delete[] data_;
#else
            if (data_ != nullptr) {
              msync(data_, vertex_sum_num_ * element_size_, MS_SYNC);
              munmap(data_, vertex_sum_num_ * element_size_);
            }
            if (fd_ != -1) {
              close(fd_);
            }
#endif
#ifdef MMAP_MLOCK
            printf("@mlock: open\n");
#endif
#ifdef MEM_MALLOC
            printf("@memlock: open\n");
#endif
            printf("~Size of Cold Level Index mmap: %lu MB \n", 
                    ((vertex_sum_num_ * element_size_) >> 20));
          }

          void adjust_file_size() {
            VertexId_t new_size = vertex_sum_num_ * 1.2;
            size_t length = vertex_sum_num_ * element_size_;
            size_t new_length = new_size * element_size_;

#ifdef MEM_MALLOC
          char* data_2_ = new char[new_length];
          memcpy(data_2_, data_, length);
          delete[] data_;
          data_ = data_2_;
#else
            ///------------------------------
            if (fd_ != -1 && 
                ftruncate(fd_, new_length) != 0) {
              close(fd_);
              perror("Adjust mmap file error: ");
              throw std::runtime_error("Error adjusting file size");
            }

#ifdef MMAP_MLOCK
            // 锁定内存区域
            if (munlock(data_, length) == -1) {
                perror("munlock");
                exit(0);
            }
#endif

            // 下面的应该不需要映射的，参考livegraph
            data_ = static_cast<char *>(mmap(nullptr, new_length,
                                                      PROT_READ | PROT_WRITE,
                                                      MAP_SHARED, fd_,
                                                      0));
            // 重新映射文件
            //  ref: https://sites.uclouvain.be/SystInfo/usr/include/sys/mman.h.html
            // data_ = static_cast<char *>(mremap(data_, length, new_length, MREMAP_MAYMOVE));
            if (data_ == MAP_FAILED) {
              close(fd_);
              perror("mremap of mmap: ");
              throw std::runtime_error("Error mapping file to memory");
            }

#ifdef MMAP_MLOCK
            // 锁定新扩展的内存区域
            if (mlock(data_, new_length) == -1) {
                perror("mlock");
                exit(0);
            }
#endif
#endif
            ///-------------------------------------------------------------------

            vertex_sum_num_ = new_size;

            printf("Adjusting Level Index File Size to %lu MB of level_%d\n", 
                    ((new_length) >> 20), level_num_);
          }

          size_t get_vertex_sum_num() const {
            return vertex_sum_num_;
          }
        };



      public:
        MulLevelIndexWrapper()
#if INDEX_MAP_TYPE == 1 || INDEX_MAP_TYPE == 2
                      : vertex_to_hot_array_(NULLPOINTER)
#endif 
                      {}

        MulLevelIndexWrapper(const std::string &db_dir, 
                             VertexId_t vertex_num) 
                    : 
#if INDEX_MAP_TYPE == 1 || INDEX_MAP_TYPE == 2
                      vertex_to_hot_array_(NULLPOINTER),
#endif
                      cold_index_array_wrapper_(
                        new Cold_index_array_wrapper(db_dir, vertex_num,
                                                     COLD_LEVEL_NUM)),
#ifdef MMAP_HOT
                      hot_index_array_wrapper_(
                        new MulLevelIndexMMapArray(db_dir, 128, HOT_LEVEL_NUM)) {
#else
                      hot_index_array_wrapper_(
                        new Hot_index_array_wrapper()) {
#endif
#if INDEX_MAP_TYPE == 0
          vertex_to_hot_array_.resize(vertex_num, 0);
#endif
        }

        void init(VertexId_t v_id) {
#if INDEX_MAP_TYPE == 0
          if (v_id >= vertex_to_hot_array_.size()) {
            vertex_to_hot_array_.resize(vertex_to_hot_array_.size() * 1.2, 0);
          }
#endif
          char* ptr = cold_index_array_wrapper_
            ->get_level_index_ptr_by_array_id(v_id);
          MulLevelIndexWithDiffSize level_index 
            = MulLevelIndexWithDiffSize(ptr, COLD_LEVEL_NUM);
          level_index.init(COLD_LEVEL_NUM);
        }

        // 注意: 只返回一个新的level_index,并为将其添加到vid_to_array_index_中进行索引
        // 需要调用者在填充内容后，调用设置函数，将其array_id加入vid_to_array_index_
        char* get_new_level_index_ptr_by_vid_and_level_num (VertexId_t v_id, 
                                                            int level_num,
                                                            VertexId_t& array_id) {
          if (level_num != COLD_LEVEL_NUM && level_num != HOT_LEVEL_NUM) {
            throw std::runtime_error("Error level_num="+std::to_string(level_num));
          }
          char* ptr = nullptr;
          if (level_num == COLD_LEVEL_NUM) {
            ptr = cold_index_array_wrapper_->get_level_index_ptr_by_array_id(v_id);
            array_id = v_id;
          } else {
            ptr = hot_index_array_wrapper_->get_new_array_id_and_ptr(array_id);
          }
          // std::cout << "--- new level=" << level_num 
          //           << " v_id=" << v_id
          //           << " array_id=" << array_id
          //           << std::endl;
          return ptr;
        }

        // 批量获取
        void get_batch_new_level_index_ptr_by_level_num (
            std::vector<std::pair<VertexId_t, char*>>& free_ids,
            int batch_size) {
          hot_index_array_wrapper_->get_batch_new_array_id_and_ptr(free_ids, batch_size);
        }
    
        char* get_level_index_ptr_by_vid (VertexId_t v_id,
                                          int& level_num,
                                          VertexId_t& array_id) {
          level_num = COLD_LEVEL_NUM;
          if (vertex_to_hot_array_.find(v_id, array_id)) {
            level_num = HOT_LEVEL_NUM;
          }

          // std::cout << " vertex_to_hot_array_.size=" << vertex_to_hot_array_.size()
          //           << std::endl;
 
          char* ptr = nullptr;
          if (level_num == COLD_LEVEL_NUM) {
            ptr = cold_index_array_wrapper_->get_level_index_ptr_by_array_id(v_id);
            array_id = v_id;
          } else {
            ptr = hot_index_array_wrapper_->get_level_index_by_array_id(array_id);
          }
          // std::cout << "---level=" << level_num 
          //           << " v_id=" << v_id
          //           << " array_id=" << array_id
          //           << std::endl;
          return ptr;
        }

        void insert_hot_hash(VertexId_t v_id, VertexId_t array_id) {
          vertex_to_hot_array_.insert(v_id, array_id);
        }

        void recycle_array_id_by_array_id(VertexId_t v_id, int array_id, 
                                          int level_num, bool have_vid) {
          assert(level_num == HOT_LEVEL_NUM);

          hot_index_array_wrapper_->recycle_array_id(array_id);
          if (have_vid) {
            vertex_to_hot_array_.erase(v_id);
          }
        }

        ~MulLevelIndexWrapper () {
          // delete hot_index_array_wrapper_;
          // delete cold_index_array_wrapper_;

          printf("~MulLevelIndexWrapper\n");
        }
    };


};  // namespace lsmgraph


#endif // DATASTRUCTS_H
