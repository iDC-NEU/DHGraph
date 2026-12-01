#pragma once



#include "core/SSTable.h"
#include "core/file_error.h"

#include <fstream>

#include <iostream>

#include <string>

#include <queue>

#include <stdlib.h>

#include <optional>

#include <functional>

#include <fcntl.h>

#include <sys/stat.h>

#include <sys/types.h>

#include <mutex>

#include <fstream>

#include <ctime>



#include "core/file.h"

#include "core/utils.h"

#include "core/types.h"

#include "core/cache/BufferManager.h"

#include "core/graph/edge.h"

#include "core/graph/edge_record.h"

#include "core/version_set.h"

#include "util/livegraph/futex.hpp"

#include "util/concurrent_queue.h"

#include "util/atomic.hpp"

#include "core/cache/SSTDataManager.h"

#include "core/superversion.h"
#include "core/maintenance_io.h"

#include "core/del_record_manage.h"



using Futex = livegraph::Futex;



namespace lsmgraph {



class SuperVersion;



struct Anchor{

  VertexId_t begin;

  size_t range_size;



  Anchor () {}



  Anchor (VertexId_t _begin, size_t _range_size) 

          : begin(_begin), range_size(_range_size) {}



  void print() {

    std::cout << " Anchor: begin=" << begin

              << " range_size=" << range_size

              << std::endl;

  }

};



struct WayAnchor{

  VertexId_t begin;

  VertexId_t end;

  EdgeOffset_t offset;    // edge offset



  VertexId_t index_start_offset;    // index id

  size_t index_num;       // index num

  size_t range_size;      // edge_offset range size

  std::string path;       // file path, 鍚庨潰鎹㈡垚fid

  FileId_t fid;

  bool is_input_0;



  WayAnchor () {}



  WayAnchor (VertexId_t _begin, VertexId_t _end, 

             EdgeOffset_t _offset,

             VertexId_t _index_start_offset,

             size_t _index_num,

             size_t _range_size,

             std::string _path,

             FileId_t _fid,

             bool _is_input_0)

             :begin(_begin), 

              end(_end), 

              offset(_offset), 

              index_start_offset(_index_start_offset),

              index_num(_index_num),

              range_size(_range_size),  

              path(_path),

              is_input_0(_is_input_0),

              fid(_fid) {}



  void print() {

    std::cout << " WayAnchor: begin=" << begin

              << " end=" << end

              << " offset=" << offset

              << " _index_start_offset=" << index_start_offset

              << " _index_num=" << index_num

              << " range_size=" << (range_size/sizeof(EdgeBody_t))

              // << " path=" << path

              << " _fid=" << fid

              << " is_input_0=" << is_input_0

              << std::endl;

  }

};



class Way{

public:

    Way(SSTableCache *c, BufferManager& buffer_manager):

            remain_edge_cnt_(c->header.size),

            total_edge_cnt_(c->header.size),

            total_index_cnt_(c->header.index_size),

            index_start_offset_(total_edge_cnt_*sizeof(EdgeBody_t)),

            edge_start_offset_(0),

            property_start_offset_(0),

            path_(c->path),

            fid_(c->header.timeStamp),

            buffer_manager_(buffer_manager) { }



    Way(BufferManager& buffer_manager,

        size_t index_num,

        EdgeOffset_t index_offset,

        size_t edge_num,

        std::string& path, // 鏀规垚fid

        FileId_t fid,

        bool is_input_0):

            total_index_cnt_(index_num),

            index_start_offset_(index_offset),

            remain_edge_cnt_(edge_num),

            total_edge_cnt_(edge_num),

            path_(path),

            fid_(fid),

            buffer_manager_(buffer_manager),

            is_input_0_(is_input_0) { }



    void Init () {

        assert(total_index_cnt_ <= MAX_INDEX_NUM);



        e_file_fd = open(path_.c_str(), O_RDONLY);
        if (e_file_fd < 0) {
            const int error = errno;
            ThrowFileError("open SST for compaction", path_, error);
        }
        p_file_fd = open((path_+"_p").c_str(), O_RDONLY);
        if (p_file_fd < 0) {
            const int error = errno;
            close(e_file_fd);
            e_file_fd = -1;
            ThrowFileError("open SST property file for compaction", path_ + "_p", error);
        }



        // debug

        // if (fid_ == 4135) {

        //   std::cout << "\n============================================" << std::endl;

        //   std::cout << " total_index_cnt_=" << total_index_cnt_

        //             << " total_edge_cnt_=" << total_edge_cnt_

        //             << " index_start_offset_=" << index_start_offset_

        //             << std::endl;

        // }



        index_buffer_ = new Index[total_index_cnt_];

        ReadIndex(total_index_cnt_);



        assert(total_index_cnt_ > 0);

        edge_start_offset_ = index_buffer_[0].offset;



        // body_buffer_ = new EdgeBody_t[BODY_BUFFER_SIZE];

        body_buffer_ = buffer_manager_.GetEdgeBodyBuffer();

        FillBodyBuffer();



        assert(total_edge_cnt_ > 0);

        property_start_offset_ = body_buffer_[0].get_prop_pointer();



        // debug

        // if (fid_ == 4135) {

        //   std::cout << " edge_start_offset_=" << edge_start_offset_

        //             << std::endl;

        //   body_buffer_[0].print();

        //   body_buffer_[1].print();

        //   body_buffer_[total_edge_cnt_-1].print();

        //   body_buffer_[total_edge_cnt_-2].print();

        //   std::cout << " property_start_offset_=" << property_start_offset_

        //             << std::endl;

        //   for (int i = 0; i < total_index_cnt_; i++) {

        //     std::cout << " src=" << index_buffer_[i].key

        //               << " offset=" << index_buffer_[i].offset

        //               << std::endl;

        //   }

        // }



        // property_buffer_ = new char[PROPERTY_BUFFER_SIZE];

        property_buffer_ = buffer_manager_.GetPropertyBuffer();

        FillPropertyBuffer();

    }



    void FreeBuffer() {

        if (index_buffer_ != nullptr) {

          delete[] index_buffer_;

          buffer_manager_.FreeEdgeBodyBuffer(body_buffer_);

          buffer_manager_.FreePropertyBuffer(property_buffer_);

          index_buffer_ = nullptr;

          body_buffer_ = nullptr;

          property_buffer_ = nullptr;

        }

        if (e_file_fd != -1) {

          close(e_file_fd);

          close(p_file_fd);

          e_file_fd = -1;

          p_file_fd = -1;

        }

      has_released = true;

    }



    // Byte range in this file of the vertex whose record NextEdgeRecord last
    // returned (its index entry and the next one).
    uint32_t VertexBegin() const { return index_buffer_[index_ptr_].offset; }
    uint32_t VertexEnd() const { return index_buffer_[index_ptr_ + 1].offset; }

    bool IsReleased(){

      return has_released;

    }



    ~Way() {

        if (e_file_fd != -1) {

          close(e_file_fd);

          close(p_file_fd);

        }

        if (index_buffer_ != nullptr) {

          delete[] index_buffer_;

          buffer_manager_.FreeEdgeBodyBuffer(body_buffer_);

          buffer_manager_.FreePropertyBuffer(property_buffer_);

          std::cout << " error: don't freebuffer in way." << std::endl;

        }

    }



    auto NextEdgeRecord() -> std::optional<EdgeRecord> {

        if(EdgeBodyOffset() >= index_buffer_[index_ptr_+1].offset) {

            // need to change src vertex

            index_ptr_++;

            if(index_ptr_ >= total_index_cnt_-1) {

                return std::nullopt;

            }

        }

        auto edge_body = CurEdgeBody();

        remain_edge_cnt_--;

        if(body_ptr_ == BODY_BUFFER_SIZE-1) {

            FillBodyBuffer();

        } else {

            body_ptr_++;

        }



        if(remain_edge_cnt_ == 0) {

            lseek(p_file_fd, 0L, SEEK_END);  // 杩欓噷鏄共鍢涳紵

        }



        size_t prop_len = CurEdgeBody().get_prop_pointer() - 

                          edge_body.get_prop_pointer();

        assert(prop_len <= PROPERTY_BUFFER_SIZE);

        if(prop_buffer_ptr_+prop_len > PROPERTY_BUFFER_SIZE) {  // 杩欓噷鏄锛屽綋鍓嶈竟鐨刾roperty鍙兘鍙湁閮ㄥ垎鍦╞uffer,灏卞幓浠庢枃浠堕噸鏂拌鍙栵紝涓斾粠杩欐潯杈圭殑property绗竴涓瓧鑺傚寮€濮嬭锛岃繖閲岀浉褰撲簬璇ヨ竟鏈夐儴鍒嗗唴瀹硅鍙栦簡2娆°€?
            FillPropertyBuffer();

        }

        // The property reader is bounded by its actual buffer, not by an
        // unrelated payload-size heuristic (e.g. 150 KiB is valid here).
        assert(prop_buffer_ptr_ + prop_len <= PROPERTY_BUFFER_SIZE);

        auto prop = Slice(property_buffer_+prop_buffer_ptr_, prop_len);

        prop_read_cnt_ += prop_len;

        prop_buffer_ptr_ += prop_len;

        return std::optional<EdgeRecord>{std::in_place, CurSrcVertex(), edge_body, prop}; // OPTME:

        // 杩欓噷璋冪敤涓ゆ鍑芥暟锛屽苟璁块棶buffer鏁扮粍涓ゆ浜嗭紒

    }



    const std::string& GetPath() const { return path_; }

    FileId_t GetFildId() {

        return fid_; 

    }



    bool Is_input_0() {

      return is_input_0_;

    }



private:

    auto CurSrcVertex() const -> VertexId_t{

        assert(index_ptr_ >= 0);

        return index_buffer_[index_ptr_].key;

    }



    // TODO: 鎰熻杩欎釜offset娌℃湁蹇呰鎸夊瓧鑺傝褰曪紝璁板綍杈规暟灏卞ソ浜?
    auto EdgeBodyOffset() -> EdgeOffset_t {

        return edge_start_offset_ 

                  + (total_edge_cnt_-remain_edge_cnt_)*sizeof(EdgeBody_t);

    }



    auto CurEdgeBody() const -> EdgeBody_t {

        assert(body_ptr_ < BODY_BUFFER_SIZE);

        return body_buffer_[body_ptr_];

    }



    void ReadIndex(size_t index_cnt) {

        index_ptr_ = 0;

        lseek(e_file_fd, 


              //   + index_cnt*sizeof(Index) - index_start_offset_),

              index_start_offset_,

              SEEK_SET);

        auto read_bytes = read(e_file_fd, index_buffer_, index_cnt*sizeof(Index));

        assert(read_bytes == index_cnt*sizeof(Index));

        // for(int i=0; i<index_cnt; i++) {

        //     std::cout << "index: " << index_buffer_[i].key << " " << index_buffer_[i].offset << std::endl;

        // }

        // std::cout << "finish" << std::endl;

    }





    void FillBodyBuffer() {

        auto body_cnt = std::min(BODY_BUFFER_SIZE, remain_edge_cnt_);

        lseek(e_file_fd, 

              (total_edge_cnt_-remain_edge_cnt_)*sizeof(EdgeBody_t)

                + edge_start_offset_, 

              SEEK_SET);

        auto read_bytes = read(e_file_fd, (char*)body_buffer_, body_cnt*sizeof(EdgeBody_t));



        assert(read_bytes == body_cnt*sizeof(EdgeBody_t));

        body_ptr_ = 0;



        // debug

        // { 

        //   std::cout << " full body buffer: body_cnt=" << body_cnt << std::endl;

        //   for (int i = 0; i < body_cnt; i++) {

        //     body_buffer_[i].print();

        //   }

        // }

    }



    void FillPropertyBuffer() {

//        auto should_read = std::min(BODY_BUFFER_SIZE, remain_edge_cnt_);

//        property_ifs_.seekg(prop_read_cnt_, ios::beg);

        // ToDo: 搴旇鐢变簬鏈夊垎娈佃鐨勬儏鍐碉紝闇€瑕佽缃洿鍔犵簿纭殑璇诲彇澶у皬锛宻hould_read=濂藉儚鏃犳硶鎻愬墠鐭ラ亾澶у皬

        lseek(p_file_fd, prop_read_cnt_ + property_start_offset_, SEEK_SET);

        auto read_bytes = read(p_file_fd, 

                               (char*)property_buffer_, 

                               PROPERTY_BUFFER_SIZE);

        assert(read_bytes != 0);

        prop_buffer_ptr_ = 0;

    }

private:

    int e_file_fd = -1;

    int p_file_fd = -1;



    Index *index_buffer_ = nullptr;;

    size_t index_ptr_;  // 鎸囧悜buffer涓緟鍚堝苟鐨勭涓€涓厓绱?


    EdgeBody_t *body_buffer_ = nullptr;;

    size_t body_ptr_;



    char *property_buffer_ = nullptr;;

    size_t prop_buffer_ptr_=0;



    const size_t total_edge_cnt_;

    const size_t total_index_cnt_;



    EdgeOffset_t edge_start_offset_;

    EdgeOffset_t property_start_offset_;

    const EdgeOffset_t index_start_offset_;



    size_t remain_edge_cnt_;  // 褰撳墠鏂囦欢鍓╀綑寰呮帓搴忓厓绱犳暟閲? 鍙兘鍦╞uffer涔熷彲鑳藉湪鏂囦欢

    size_t prop_read_cnt_=0;  // 宸茬粡鍐叉枃浠朵腑澶勭悊鐨刾roperty



    std::string path_;

    FileId_t fid_;

    BufferManager& buffer_manager_;



    bool is_input_0_ = false;

    bool has_released = false;

}; // Way





/**

 * 鐢ㄤ簬灏嗗涓獁ay鐨勫悎骞舵暟鎹啓鍏ュ埌鏂扮殑鏂囦欢涓紝鐢变簬鏂囦欢size鐨勯檺鍒讹紝鍙兘浼氬啓鍏ュ涓枃浠讹紝骞朵笖鐢变簬buffer闄愬埗锛屽彲鑳戒竴涓枃浠跺垎澶氭壒鍐欏叆銆?
 * 娉ㄦ剰锛氫竴娆″悎骞惰繃绋嬪彧鏋勫缓涓€娆STableWriter瀵硅薄銆?
*/

class SSTableWriter {

public:

    // Writes all bytes or throws with the file path and errno (a failed
    // write used to be ignored, leaving a short or missing SST behind).
    void WriteAll(int fd, const void* buf, size_t size) {
        const char* p = static_cast<const char*>(buf);
        while (size > 0) {
            const ssize_t n = write(fd, p, size);
            if (n < 0) {
                const int error = errno;
                if (error == EINTR) continue;
                ThrowFileError("write SST", fd == p_file_fd ? p_path_for_errors_ : path_, error);
            }
            p += n;
            size -= static_cast<size_t>(n);
        }
    }
    std::string p_path_for_errors_;

    SSTableWriter(std::vector<std::vector<SSTableCache*>*>& fileMetaCache,

                  LevelIndex *vid_to_levelIndex,

            #ifdef MMAP_LEVEL_INDEX

                  MulLevelIndexSharedArray& vid_to_mullevelIndex,

            #elif defined(MMAP_DIFF_SIZE_LEVEL_INDEX)

                  MulLevelIndexArrayWrapper* vid_to_mullevelIndex,

            #elif defined(MMAP_COLD_HOT_LEVEL_INDEX)

                  MulLevelIndexWrapper* vid_to_mullevelIndex,

            #else

                  MulLevelIndex *vid_to_mullevelIndex,

            #endif

                  Futex *vertex_futexes,

                  RWLock_t *vertex_rwlocks,

                  Level_t *vertex_max_level,

                  FileId_t min_level_0_fid,

                  int level,

                  BufferManager& buffer_manager,

                  std::vector<std::mutex*>& tablecache_mutex,

                  VersionEdit& version_edit,

                  SSTDataManager& sstdata_manager, MaintenanceIOCounter* io = nullptr):
                                    maintenance_io_(io),

                                    level_(level),

                                    fileMetaCache_(fileMetaCache),

                                    vid_to_levelIndex_(vid_to_levelIndex),

                                    vid_to_mullevelIndex_(vid_to_mullevelIndex),

                                    vertex_futexes_(vertex_futexes),

                                    vertex_rwlocks_(vertex_rwlocks),

                                    vertex_max_level_(vertex_max_level),

                                    min_level_0_fid_(min_level_0_fid),

                                    buffer_manager_(buffer_manager),

                                    tablecache_mutex_(tablecache_mutex),

                                    version_edit_(version_edit),

                                    sstdata_manager_(sstdata_manager) {

        // edge_body_buffer_ = new EdgeBody_t[BODY_BUFFER_SIZE];

        // edge_index_buffer_ = new Index[MAX_INDEX_NUM];

        // p_file_content_ = new char[PROPERTY_BUFFER_SIZE];

        // std::cout << " GetMaxIndexBufferNum()=" << buffer_manager_.GetMaxIndexBufferNum() << std::endl;

        edge_body_buffer_ = buffer_manager_.GetEdgeBodyBuffer();

        edge_index_buffer_ = buffer_manager_.GetMaxIndexBuffer();

        p_file_content_ = buffer_manager_.GetPropertyBuffer();



        // std::cout << " GetMaxIndexBufferNum()=" << buffer_manager_.GetMaxIndexBufferNum() << std::endl;



    }



    void Init(const std::string& efile_name, const std::string &pfile_name, 

              VertexId_t first_src, const uint64_t timestamp) {

        // init data

        timestamp_ = timestamp;

        edge_ptr_ = 0;

        edge_cnt_ = 0;

        index_cnt_ = 0;

        p_ptr_ = 0;

        p_file_size_ = 0;


        cur_src_vtx_ = INVALID_VERTEX_ID;

        first_src_ = first_src;  // 鏄惁鏈夊繀瑕侊紝绗竴娆＄‘瀹炲繀瑕?


        // new a file

        e_file_fd = -1;

        p_file_fd = -1;

        // std::cout << " new efile_name=" << efile_name 

        //           << " fid=" << timestamp

        //           << std::endl;

        path_ = std::move(efile_name);

        e_file_fd = open(path_.c_str(), O_WRONLY|O_CREAT, 0644);
        if (e_file_fd < 0) {
            const int error = errno;
            ThrowFileError("create SST", path_, error);
        }
        p_file_fd = open(pfile_name.c_str(), O_WRONLY|O_CREAT, 0644);
        if (p_file_fd < 0) {
            const int error = errno;
            close(e_file_fd);
            e_file_fd = -1;
            ThrowFileError("create SST property file", pfile_name, error);
        }
        p_path_for_errors_ = pfile_name;

    }



    ~SSTableWriter() {

        // delete[] edge_body_buffer_;

        // delete[] edge_index_buffer_;

        // delete[] p_file_content_;

        // std::cout << " ~GetMaxIndexBufferNum()=" << buffer_manager_.GetMaxIndexBufferNum() << std::endl;

        buffer_manager_.FreeEdgeBodyBuffer(edge_body_buffer_);

        buffer_manager_.FreeMaxIndexBuffer(edge_index_buffer_);

        buffer_manager_.FreePropertyBuffer(p_file_content_);

        // std::cout << " ~GetMaxIndexBufferNum()=" << buffer_manager_.GetMaxIndexBufferNum() << std::endl;

    };





    // if e_file full before Write, then return false, else return true

    auto Write(EdgeRecord &edge_record) -> bool {

        // if (edge_record.src_ == 13) {

          // edge_record.print(); // debug

          // std::cout << "      write to fid=" << timestamp_ << std::endl;

        // }


        auto const src = edge_record.src_;



        if(src != cur_src_vtx_) {

            if(CurSize() >= MAX_EFILE_SiZE) {

                // std::cout << " reached a file max_size, write to a file..." << std::endl;

                WriteEnd();

                return false;

            }

            cur_src_vtx_ = src;

            edge_index_buffer_[index_cnt_++] = Index{src, (EdgeOffset_t)(edge_cnt_ * sizeof(EdgeBody_t))};

            assert(index_cnt_ < MAX_INDEX_NUM);

        }

        

        if(p_ptr_ + edge_record.prop_.size() >= PROPERTY_BUFFER_SIZE) { // 灏嗛槇鍊艰皟灏忚繘琛屾祴璇?
            // flush property buffer to disk

            WriteAll(p_file_fd, p_file_content_, p_ptr_);

            p_ptr_ = 0;

        }



        // write edge prop

        // edge_record.print();

        // std::cout << " p_ptr_=" << p_ptr_ 

        //           << " edge_record.prop_.size()=" << edge_record.prop_.size()

        //           << " PROPERTY_BUFFER_SIZE=" << PROPERTY_BUFFER_SIZE

        //           << std::endl;

        assert(p_ptr_ + edge_record.prop_.size() < PROPERTY_BUFFER_SIZE);

        memcpy(p_file_content_ + p_ptr_, edge_record.prop_.data(), edge_record.prop_.size());

        p_ptr_ += edge_record.prop_.size();

        assert(p_ptr_ < PROPERTY_BUFFER_SIZE);



        // write edge body

        edge_body_buffer_[edge_ptr_++] = EdgeBody_t{edge_record.dst_, edge_record.seq_, p_file_size_, edge_record.marker_};

        if(edge_ptr_ >= BODY_BUFFER_SIZE - 1) { // 涓哄摠鍏电暀涓€涓?
            WriteAll(e_file_fd, edge_body_buffer_, edge_ptr_*sizeof(EdgeBody_t));

            edge_ptr_ = 0;

        }



        // update status

        p_file_size_ += edge_record.prop_.size();

        edge_cnt_++;



        return true;

    }



    // 鏂囦欢鏈熬鐨勫啓鍏?
    void WriteEnd() {

        // std::cout << " write to disk..." << std::endl;

        // flush body buffer

        assert(edge_ptr_ + 1 < BODY_BUFFER_SIZE);

        edge_body_buffer_[edge_ptr_++] = EdgeBody_t{INVALID_VERTEX_ID, 0, 

                                                    p_file_size_, 0};

        WriteAll(e_file_fd, edge_body_buffer_, edge_ptr_*sizeof(EdgeBody_t));



        // flush index buffer

        assert(index_cnt_ + 1 < MAX_INDEX_NUM);

        edge_index_buffer_[index_cnt_++] = 

            Index{INVALID_VERTEX_ID, (EdgeOffset_t)(edge_cnt_ * sizeof(EdgeBody_t))}; // index鍝ㄥ叺

        WriteAll(e_file_fd, edge_index_buffer_, 

                            index_cnt_*sizeof(Index));







        SSTableCache *temp_filemeta_cache = new SSTableCache(sstdata_manager_);



      #ifdef MULTI_LEVEL_VERSION

        version_edit_.AddDownLevelFile(temp_filemeta_cache);

      #endif






        temp_filemeta_cache->path = path_;



        // write header

        // Header header;

        temp_filemeta_cache->header.size = edge_cnt_ + 1;

        temp_filemeta_cache->header.index_size = index_cnt_;

        temp_filemeta_cache->header.timeStamp = timestamp_;

        temp_filemeta_cache->header.minKey = first_src_;

        temp_filemeta_cache->header.maxKey = cur_src_vtx_;

        WriteAll(e_file_fd, &temp_filemeta_cache->header, 

                            sizeof(Header));

        

        // flush prop buffer

        WriteAll(p_file_fd, p_file_content_, p_ptr_);

        



        // 鍒锋柊鏂囦欢鏁版嵁鍒扮鐩?
        //   杩欓噷濡傛灉鍒风洏浼氬鑷村啓IOPS闄嶄綆30%. 鏄惁淇濊瘉memtable鍒风洏灏辫?

        if (fdatasync(e_file_fd) == -1) {

          const int error = errno;
          ThrowFileError("fdatasync SST", path_, error);

        }

        if (fdatasync(p_file_fd) == -1) {

          const int error = errno;
          ThrowFileError("fdatasync SST property file", p_path_for_errors_, error);

        }



        close(e_file_fd);

        close(p_file_fd);
        if (maintenance_io_) maintenance_io_->AddWrite(SSTPairBytes(path_));



        sstdata_manager_.put_data(timestamp_, temp_filemeta_cache->header.size,

                              reinterpret_cast<uintptr_t>(temp_filemeta_cache));



        // 闇€瑕佽€冭檻骞跺彂锛岃矊浼煎湪骞跺彂鍚堝苟鏃讹紝涓嶄細澶氫釜绾跨▼鎿嶄綔鍚屼竴涓偣锛屽洜涓哄ぇ瀹跺垎娈靛悎骞剁殑锛屼富瑕?
        // 骞跺彂瀹夊叏鏉ユ簮浜庤锛屽緱淇濊瘉璇绘椂鍘熷瓙鐨勮銆?
        // update levelindex

        if (FLAGS_support_mulversion== false) {

          for(int32_t i = 0; i < index_cnt_ - 1; ++i) {

            // 闇€瑕侀噸缃甽evel灞傜殑绱㈠紩涓烘棤鏁堝€硷紝骞舵洿鏂發evel+1灞傜殑绱㈠紩

            int index_id = edge_index_buffer_[i].key * LEVEL_INDEX_SIZE + level_;

            if (level_ > 0) {

              FileId_t input0_fid = vid_to_levelIndex_[index_id-1].get_fileID();

              if (input_0_fidset_.find(input0_fid) != input_0_fidset_.end()) {

                  // ToDo: 闇€瑕佸姞閿?
                  vid_to_levelIndex_[index_id-1].set_fileID(INVALID_File_ID);

              }

            }

            LevelIndex& findex = vid_to_levelIndex_[index_id];

            FileId_t fid = timestamp_;

            // ToDo: 闇€瑕佸姞閿?
            findex.set_fileID(fid);

            findex.set_offset(edge_index_buffer_[i].offset);

            findex.set_next_offset(edge_index_buffer_[i+1].offset);

            write_max(&vertex_max_level_[edge_index_buffer_[i].key], Level_t(level_+2));

          }

        } else {

#if defined(MMAP_DIFF_SIZE_LEVEL_INDEX) || defined(MMAP_COLD_HOT_LEVEL_INDEX)

          FileId_t fid = timestamp_;

          // 鎵归噺鐢宠绌洪棿

  #ifdef MMAP_DIFF_SIZE_LEVEL_INDEX

          std::vector<std::vector<std::pair<VertexId_t, 

                                  char*>>> level_index_free_ids(MAX_LEVEL);

  #elif defined(MMAP_COLD_HOT_LEVEL_INDEX)

          std::vector<std::pair<VertexId_t, char*>> level_index_free_ids;

          int used_ptr = 0;

  #endif





  #ifdef MMAP_DIFF_SIZE_LEVEL_INDEX

          for(int32_t i = 0; i < index_cnt_ - 1; ++i) {

    #ifdef OPT_MERGE_MULTI_LEVEL

            // 杩欎釜鍦╠iff size涓嬪彲鑳介渶瑕佷慨鏀?
            for (int levelID = 0; levelID < LEVEL_INDEX_SIZE; levelID++) {

              if (levelID == level_ - 1 || levelID == level_) {

                continue;

              }

              if (findex.getCopyFlag(levelID)) {

                findex.set_fileID(levelID, INVALID_File_ID);

                findex.setCopyFlag(levelID, 0);

              }

            }

    #endif

            write_max(&vertex_max_level_[edge_index_buffer_[i].key], 

                      Level_t(level_+2));

            update_level_index(edge_index_buffer_[i].key, 

                                  level_+1 /*compact to this level*/,

                                  fid,

                                  edge_index_buffer_[i].offset,

                                  edge_index_buffer_[i+1].offset,

                                  min_level_0_fid_+1

                                  ,level_index_free_ids);

          }

          // 鍓╀綑鐨勯渶瑕佸洖鏀?
          for (int i = 0; i < level_index_free_ids.size(); i++) {

            for (auto& id : level_index_free_ids[i]) {

              vid_to_mullevelIndex_->recycle_array_id_by_array_id(i + 1, 

                                                                  id.first

                                                                  );

            }

          }

          level_index_free_ids.clear();



  #elif defined(MMAP_COLD_HOT_LEVEL_INDEX)

          for(int32_t i = 0; i < index_cnt_ - 1; ++i) {

    #ifdef OPT_MERGE_MULTI_LEVEL

            // 杩欎釜鍦╠iff size涓嬪彲鑳介渶瑕佷慨鏀?
            for (int levelID = 0; levelID < LEVEL_INDEX_SIZE; levelID++) {

              if (levelID == level_ - 1 || levelID == level_) {

                continue;

              }

              if (findex.getCopyFlag(levelID)) {

                findex.set_fileID(levelID, INVALID_File_ID);

                findex.setCopyFlag(levelID, 0);

              }

            }

    #endif

            write_max(&vertex_max_level_[edge_index_buffer_[i].key], 

                      Level_t(level_+2));

            update_level_index_by_hot(edge_index_buffer_[i].key, 

                                  level_+1 /*compact to this level*/,

                                  fid,

                                  edge_index_buffer_[i].offset,

                                  edge_index_buffer_[i+1].offset,

                                  min_level_0_fid_+1

                                  ,level_index_free_ids

                                  ,used_ptr);

          }

          // 鍓╀綑鐨勯渶瑕佸洖鏀?
          for (int i = used_ptr; i < level_index_free_ids.size(); i++) {

            // std::cout << " recycle: id=" << level_index_free_ids[i].first

            //           << " used_ptr=" << used_ptr

            //           << std::endl;

            vid_to_mullevelIndex_->recycle_array_id_by_array_id(0, 

                                      level_index_free_ids[i].first,

                                      HOT_LEVEL_NUM, false);

          }

          level_index_free_ids.clear();

  #endif

#else

          for(int32_t i = 0; i < index_cnt_ - 1; ++i) {

            vertex_rwlocks_[edge_index_buffer_[i].key].WriteLock();

            MulLevelIndex& findex = 

                               vid_to_mullevelIndex_[edge_index_buffer_[i].key];

//            if (edge_index_buffer_[i].key == 1) {

//              printf("write end begin:\n");

//              for (int i = 0; i < 4; ++i){

//                printf("fid: %d, offset: %d, next offset: %d\n",

//                       findex.get_fileID(i),

//                       findex.get_offset(i),

//                       findex.get_next_offset(i));

//              }

//            }



#ifdef OPT_MERGE_MULTI_LEVEL

            for (int levelID = 0; levelID < LEVEL_INDEX_SIZE; levelID++) {

              if (levelID == level_ - 1 || levelID == level_) {

                continue;

              }

              if (findex.getCopyFlag(levelID)) {

                findex.set_fileID(levelID, INVALID_File_ID);

                findex.setCopyFlag(levelID, 0);

              }

            }

#endif

            // 娉ㄦ剰: 闇€瑕侀噸缃甽evel灞傜殑绱㈠紩涓烘棤鏁堝€硷紝骞舵洿鏂發evel+1灞傜殑绱㈠紩

            //   閲嶇疆鐨勬潯浠舵槸: 闇€瑕佷繚璇佷笂涓€灞傛枃浠剁殑fid鍦ㄦ湰娆″帇缂╃殑闆嗗悎涓紝鍚﹀垯琛ㄧず鍏跺苟涓哄弬涓? 

            if (level_ > 0) {

              FileId_t input0_fid = findex.get_fileID(level_-1);

              if (input_0_fidset_.find(input0_fid) != input_0_fidset_.end()) {

                  findex.set_fileID(level_-1, INVALID_File_ID);

              }

            }

            FileId_t fid = timestamp_;

            if (level_ == 0) {

              findex.set_min_level_0_fid(min_level_0_fid_+1);

            }

            findex.set_fileID(level_, fid);

            findex.set_offset(level_, edge_index_buffer_[i].offset);

            findex.set_next_offset(level_, edge_index_buffer_[i+1].offset);

            write_max(&vertex_max_level_[edge_index_buffer_[i].key], Level_t(level_+2));

            vertex_rwlocks_[edge_index_buffer_[i].key].WriteUnlock();

            // debug

            // std::cout << "src=" << edge_index_buffer_[i].key << std::endl;

            // findex.print();

//            if (edge_index_buffer_[i].key == 1) {

//              printf("write end finish:\n");

//              for (int i = 0; i < 4; ++i){

//                printf("fid: %d, offset: %d, next offset: %d\n",

//                       findex.get_fileID(i),

//                       findex.get_offset(i),

//                       findex.get_next_offset(i));

//              }

//            }

          }

#endif

      }



      // std::cout << " ================= after merge =================" << std::endl;

      // std::cout << " save to path_=" << path_ << std::endl;

      // std::cout << " level=" << level_ << std::endl;

      // print_ssTable(path_); // debug



      // 闇€瑕佽€冭檻骞跺彂

      // ToDo: 鍙互鍒嗗眰閿侊紝鍥犱负璇绘槸鍘嬬缉璇籰evel灞傦紝杩欓噷鍐欐槸鍒發evel+1灞傦紝浣嗘槸瀵逛簬璇讳换鍔￠偅

      //       鍎匡紝鍙兘寰楅攣

      std::lock_guard<std::mutex> lock(*tablecache_mutex_[level_+1]);

      // if(fileMetaCache_.size() <= level_+1) { // TODO: 鐩存帴鐢宠涓簃ax_level鐨刦ileMetaCache_

      //     fileMetaCache_.emplace_back(std::vector<SSTableCache*>());

      // }

      assert(fileMetaCache_.size() > level_+1);

      fileMetaCache_[level_+1]->push_back(temp_filemeta_cache);

      std::sort(fileMetaCache_[level_+1]->begin(), 

                fileMetaCache_[level_+1]->end(), 

                [](const SSTableCache *a, const SSTableCache *b){

                  return (a->header).minKey < (b->header).minKey; // Sort minkey from small to large 

      });

    }



#ifdef MMAP_DIFF_SIZE_LEVEL_INDEX

    void print_level_index(VertexId_t vid) {

      std::cout << "+++++++++++++++++++++++++++++++++++++++++++++++++++++++++++" << std::endl;

      int level_num = vid_to_mullevelIndex_->get_level_num_by_vid(vid);

      if (level_num > 0) {

        char* ptr = vid_to_mullevelIndex_->get_level_index_ptr_by_vid(vid);

        MulLevelIndexWithDiffSize level_index = MulLevelIndexWithDiffSize(ptr, level_num);

        level_index.print();

        // print_ssTable("/data/lsmgraph_data/compaction_test/" + ); // debug

      }

      std::cout << "-----------------------------------------------------------" << std::endl;

    }



    void update_level_index(VertexId_t vid, 

                            int this_level_id /*compact to this level*/,

                            FileId_t fid,

                            uint32_t offset,

                            uint32_t next_offset,

                            FileId_t min_level_0_fid

                            ,std::vector<std::vector<std::pair<VertexId_t, 

                                char*>>>& level_index_free_ids) {

      int level_num = vid_to_mullevelIndex_->get_level_num_by_vid(vid);



      int batch_size = 200; // TODO: 杩欏簲璇ユ槸涓€涓弬鏁?


      if (level_num == 0) { 

        // std::cout << "---------------U3333-----------" << std::endl;

        // 涔嬪墠涓€涓猯evel涔熸病鏈夛紝鍒欐瀯寤轰竴涓柊鐨勶紝鐒跺悗鏈眰鐨勪俊鎭～杩涘幓鍗冲彲

        VertexId_t array_id= 0;

        level_num = 1; // 鐢宠鐨刲evel > 0

        char* ptr = nullptr;



        if (batch_size <= 1) {

          // way1: 

          ptr = vid_to_mullevelIndex_->

            get_new_level_index_ptr_by_vid_and_level_num(vid, level_num, 

                                                         array_id);

        } else {

          // way2

          // 鐢宠绌洪棿锛屽厛妫€鏌ree list

          if (level_index_free_ids[level_num-1].size() == 0) {

            // 濉厖free list

            vid_to_mullevelIndex_->get_batch_new_level_index_ptr_by_level_num(

                level_index_free_ids[level_num-1], level_num, batch_size);

            // std::cout << "level_index_free_ids[level_num-1].size="

            //           << level_index_free_ids[level_num-1].size()

            //           << std::endl;

          }

          // 鑾峰緱id鍜屽湴鍧€

          auto& pari = level_index_free_ids[level_num-1].back();

          array_id = pari.first;

          ptr = pari.second;

          level_index_free_ids[level_num-1].pop_back();

          // std::cout << "level_index_free_ids[level_num-1].size="

          //             << level_index_free_ids[level_num-1].size()

          //             << std::endl;

        }



        if (ptr != nullptr) {

          MulLevelIndexWithDiffSize level_index = MulLevelIndexWithDiffSize(ptr, level_num);

          // level_index.print();

          level_index.set_level_data(0, this_level_id, fid, offset, next_offset);

          if (this_level_id == 1) {

            level_index.set_min_level_0_fid(min_level_0_fid);

          }

          // 鍔犻攣

          vertex_rwlocks_[vid].WriteLock();

          // 娣诲姞鏁扮粍绱㈠紩

          vid_to_mullevelIndex_->set_level_num_by_vid(vid, level_num);

          vid_to_mullevelIndex_->set_array_id_by_vid(vid, array_id);

          // 瑙ｉ攣

          vertex_rwlocks_[vid].WriteUnlock();

          // level_index.print();

        }

      } else { 

        // std::cout << "---------------4444-----------" << std::endl;

        // 涔嬪墠鏈塴evel-index,闇€瑕佸垽鏂笂灞傚拰鏈眰鏄惁鏈塱ndex

        // new_level_num = level_num - 涓婂眰涓簍ure + 鏈眰涓篺alse

        // if new_level_num != level_num 鍒欒〃鏄庨渶瑕佽繘琛屾敼鍙樺ぇ灏?
        // (濡傛灉涓婂眰瀛樺湪)娓呴櫎涓婂眰 + updata/add 鏈眰

        char* ptr = vid_to_mullevelIndex_->get_level_index_ptr_by_vid(vid);

        MulLevelIndexWithDiffSize level_index = MulLevelIndexWithDiffSize(ptr, level_num);

        // level_index.print();

        bool pre_level_exit = false;

        bool this_level_exit = false;

        bool ignor_pre_level = false;

        // int this_level = 1; // 涓€瀹氬ぇ浜庣瓑浜?

        for (int i = 0; i < level_num; i++) {

          // std::cout << " level_id=" << level_index.get_level_id(i) 

          //           << " fid=" << level_index.get_fileID(i) 

          //           << " offset=" << level_index.get_offset(i) 

          //           << " next_offset=" << level_index.get_next_offset(i) 

          //           << std::endl;

          if (this_level_id - 1 == level_index.get_level_id(i)) {

            pre_level_exit = true;

            if (input_0_fidset_.find(level_index.get_fileID(i)) 

                == input_0_fidset_.end()) {

              ignor_pre_level = true;

            }

          } else if (this_level_id == level_index.get_level_id(i)) {

            this_level_exit = true;

          }

        }

        int new_level_num = level_num 

            + (pre_level_exit == false && this_level_exit == false)  // L-0鍜孡-1閮芥病鏈夋椂

            - (pre_level_exit == true && this_level_exit == true

               && ignor_pre_level == false);   // l-1-n涓婁笅涓ゅ眰閮芥湁鏃跺悎骞?


        // std::cout << " pre_level_exit=" << pre_level_exit 

        //           << " this_level_exit=" << this_level_exit 

        //           << std::endl;

        // std::cout << " new_level_num=" << new_level_num << std::endl;

        // std::cout << "-------------------------------------------------" << std::endl;



        if (new_level_num != level_num) {

          // 闇€瑕佹洿鏂板ぇ灏?
          VertexId_t array_id = 0;

          char* ptr = nullptr;



          if (batch_size <= 1) {

            // way1

            ptr = vid_to_mullevelIndex_->

                get_new_level_index_ptr_by_vid_and_level_num(vid, new_level_num, 

                                                             array_id);

          } else {

            // way2

            if (level_index_free_ids[new_level_num-1].size() == 0) {

              // 濉厖free list

              vid_to_mullevelIndex_->get_batch_new_level_index_ptr_by_level_num(

                level_index_free_ids[new_level_num-1], new_level_num, batch_size);

              // std::cout << "level_index_free_ids[level_num-1].size="

              //           << level_index_free_ids[new_level_num-1].size()

              //           << std::endl;

            }

            // 鑾峰緱id鍜屽湴鍧€

            auto& pari = level_index_free_ids[new_level_num-1].back();

            array_id = pari.first;

            ptr = pari.second;

            level_index_free_ids[new_level_num-1].pop_back();

          }



          MulLevelIndexWithDiffSize new_level_index 

            = MulLevelIndexWithDiffSize(ptr, new_level_num);

          // new_level_index.print();

          // std::cout << "-------------------------------------------------" << std::endl;

          // copy old-index to new-index

          int new_level_index_id = 0;

          for (int i = 0; i < level_num; i++) {

            if (this_level_id - 1 == level_index.get_level_id(i)) {

              continue;

            } else if (this_level_id == level_index.get_level_id(i)) {

              // update 鏈眰

              new_level_index.set_level_data(new_level_index_id++, 

                                         this_level_id, fid, offset, next_offset);

            } else {

              // copy othres index

              memcpy(new_level_index.get_level_data_ptr(new_level_index_id++),

                     level_index.get_level_data_ptr(i),

                     sizeof(MulLevelIndexWithDiffSize::LevelData));

            }

          }

          assert(new_level_index_id <= new_level_num);

          if (new_level_index_id < new_level_num) {

            assert(pre_level_exit == false && this_level_exit == false);

            // 灞炰簬澧炲姞鐨勬儏鍐?鍙兘鍙戠敓鍦↙0-L1鍘嬬缉锛屽苟涓旇繖涓偣鍦↙1娌℃湁绱㈠紩锛屽湪鍏跺畠灞傛湁绱㈠紩)

            new_level_index.set_level_data(new_level_index_id++, 

                                       this_level_id, fid, offset, next_offset);

          }

          // Mirror the fixed-layout WriteEnd: any entry whose file was
          // consumed by this compaction (an input_0 file) must stop
          // referencing it, otherwise reads hit a deleted SST
          // ("No found sstdatacache").
          for (int i = 0; i < new_level_index_id; i++) {
            FileId_t efid = new_level_index.get_fileID(i);
            if (efid != fid && efid != INVALID_File_ID &&
                input_0_fidset_.find(efid) != input_0_fidset_.end()) {
              new_level_index.set_fileID(i, INVALID_File_ID);
            }
          }

          if (this_level_id == 1) {

            new_level_index.set_min_level_0_fid(min_level_0_fid);

          } else {

            new_level_index.set_min_level_0_fid(level_index.get_min_level_0_fid());

          }

          // 鍔犻攣

          vertex_rwlocks_[vid].WriteLock();

          // 鍥炴敹鏃х储寮曢」锛屾坊鍔犳柊鐨勬暟缁勭储寮曢」

          vid_to_mullevelIndex_->recycle_array_id(vid, level_num);

          vid_to_mullevelIndex_->set_level_num_by_vid(vid, new_level_num);

          vid_to_mullevelIndex_->set_array_id_by_vid(vid, array_id);

          // 瑙ｉ攣

          vertex_rwlocks_[vid].WriteUnlock();

          // level_index.print(); // debug

        } else {

          // 鍔犻攣

          vertex_rwlocks_[vid].WriteLock();

          //  淇敼绱㈠紩鍐呭

          // 涓嶉渶瑕佹洿鏂板ぇ灏? 浠呬粎鏇存柊鏈眰鐨処ndex鍐呭淇℃伅灏辫浜?
          // int pre_level_index_id = -1;

          for (int i = 0; i < level_num; i++) {

            if (this_level_id - 1 == level_index.get_level_id(i) 

                && this_level_exit == false) {

              // pre_level_index_id = i;

              assert(pre_level_exit == true 

                     && (this_level_exit == false || ignor_pre_level == true));

              // 鏈眰鍘熸潵娌℃湁鐨勬儏鍐?
              level_index.set_level_data(i, this_level_id, 

                                         fid, offset, next_offset);

              break; // 涓€瀹氬彧闇€瑕佷慨鏀逛竴椤?
            } else if (this_level_id == level_index.get_level_id(i)) {

              // update 鏈眰

              level_index.set_level_data(i, this_level_id, 

                                         fid, offset, next_offset);

              break; // 涓€瀹氬彧闇€瑕佷慨鏀逛竴椤?
            } else {

              // 涓嶉渶瑕佸姩

            }

          }

          // Mirror the fixed-layout WriteEnd: any entry whose file was
          // consumed by this compaction (an input_0 file) must stop
          // referencing it, otherwise reads hit a deleted SST
          // ("No found sstdatacache").
          for (int i = 0; i < level_num; i++) {
            FileId_t efid = level_index.get_fileID(i);
            if (efid != fid && efid != INVALID_File_ID &&
                input_0_fidset_.find(efid) != input_0_fidset_.end()) {
              level_index.set_fileID(i, INVALID_File_ID);
            }
          }

          // if (pre_level_index_id != -1) {

          // }

          if (this_level_id == 1) {

            level_index.set_min_level_0_fid(min_level_0_fid);

          }

          // 瑙ｉ攣

          vertex_rwlocks_[vid].WriteUnlock();

        }

      }

      // if (22 == vid) {

      //   print_level_index(vid);

      // }

    }

#endif





#ifdef MMAP_COLD_HOT_LEVEL_INDEX

    void update_level_index_by_hot(VertexId_t vid, 

                            int this_level_id /*compact to this level*/,

                            FileId_t fid,

                            uint32_t offset,

                            uint32_t next_offset,

                            FileId_t min_level_0_fid

                            ,std::vector<std::pair<VertexId_t, char*>>&

                              level_index_free_ids,

                            int& used_ptr) {


      int batch_size = 32; // 128; // TODO: 杩欏簲璇ユ槸涓€涓弬鏁?


      VertexId_t old_array_id= 0;

      int old_level_num = 0;

      char* ptr = vid_to_mullevelIndex_->\

          get_level_index_ptr_by_vid(vid, old_level_num, old_array_id);

      MulLevelIndexWithDiffSize level_index 

          = MulLevelIndexWithDiffSize(ptr, old_level_num);



      // std::cout << " old_level_num=" << old_level_num << std::endl;

      if (old_level_num != COLD_LEVEL_NUM && old_level_num != HOT_LEVEL_NUM) {

        throw std::runtime_error("Error level_num="+std::to_string(old_level_num));

      }

      

      // 閬嶅巻姣忎竴涓猧ndex, 灏唗his_level_id濉繘鍘?绌轰綅缃?鎴栬€呰嚜宸卞師鏈殑浣嶇疆

      // 濡傛灉: pre_level_id 鏈夋暟鎹笖瀹冪殑fid in set 鍒欓渶瑕佺疆绌?
      // 鏈€鍚庣湅鐪嬫暟閲忥紝濡傛灉鍙樼儹/鍙樺喎锛屽垯闇€瑕佽縼绉?


      vertex_rwlocks_[vid].WriteLock();



      int real_level_num = 0;

      bool is_add = false;

      for (int i = 0; i < old_level_num; i++) {

        if (level_index.get_fileID(i) != INVALID_File_ID) {

          if (this_level_id == level_index.get_level_id(i)) {

            if (is_add == false) {

              level_index.set_level_data(i, this_level_id, fid, 

                                        offset, next_offset);

              is_add = true;

              real_level_num++;

            } else {

              level_index.set_level_data(i, 0, INVALID_File_ID, 

                                        INVALID_OFFSET, INVALID_OFFSET);

            }

          } else if (level_index.get_level_id(i) == this_level_id - 1 

            && input_0_fidset_.find(level_index.get_fileID(i)) 

               != input_0_fidset_.end()) {

            if (is_add == false) {

              level_index.set_level_data(i, this_level_id, fid, 

                                        offset, next_offset);

              is_add = true;

              real_level_num++;

            } else {

              level_index.set_level_data(i, 0, INVALID_File_ID, 

                                        INVALID_OFFSET, INVALID_OFFSET);

            }

          } else {

            real_level_num++;

          }

        } else {

          if (is_add == false) {

              level_index.set_level_data(i, this_level_id, fid, 

                                        offset, next_offset);

            is_add = true;

            real_level_num++;

          }

        }

      }



      real_level_num += (!is_add);



      if (old_level_num == COLD_LEVEL_NUM && real_level_num > COLD_LEVEL_NUM) {

        // cold to hot

        VertexId_t array_id= INVALID_VERTEX_ID;



        // char* ptr = vid_to_mullevelIndex_->

        //     get_new_level_index_ptr_by_vid_and_level_num(vid, HOT_LEVEL_NUM, 

        //                                                  array_id);



        char* ptr = nullptr;



        if (batch_size > 1) {

          // if (level_index_free_ids.size() == 0) {

          if (used_ptr == batch_size || level_index_free_ids.size() == 0) {

            level_index_free_ids.clear();

            used_ptr = 0;

            vid_to_mullevelIndex_->get_batch_new_level_index_ptr_by_level_num(

                level_index_free_ids, batch_size);

            assert(level_index_free_ids.size() == batch_size);

            // std::cout << "level_index_free_ids.size="

            //           << level_index_free_ids.size()

            //           << std::endl;

            // for (auto v : level_index_free_ids) {

            //   std::cout << " " << v.first;

            // }

            // std::cout << std::endl;

          }

          // 鑾峰緱id鍜屽湴鍧€

          assert(level_index_free_ids.size() >= 1);

          // auto& pari = level_index_free_ids.back();

          auto& pari = level_index_free_ids[used_ptr++];

          array_id = pari.first;

          ptr = pari.second;

          // level_index_free_ids.pop_back();

          // std::cout << "level_index_free_ids[level_num-1].size="

          //           << level_index_free_ids.size()

          //           << " array_id=" << array_id

          //           << " used_ptr=" << used_ptr

          //           << std::endl;

        } else {

          ptr = vid_to_mullevelIndex_->

                get_new_level_index_ptr_by_vid_and_level_num(vid, HOT_LEVEL_NUM, 

                                                             array_id);

        }



        // get a new hot-index

        MulLevelIndexWithDiffSize new_level_index 

            = MulLevelIndexWithDiffSize(ptr, HOT_LEVEL_NUM);

        new_level_index.init(HOT_LEVEL_NUM);

        // copy to hot_index

        int new_id = 0;

        for (int i = 0; i < old_level_num; i++) {

          if (level_index.get_fileID(i) != INVALID_File_ID) {

            memcpy(new_level_index.get_level_data_ptr(new_id++),

                    level_index.get_level_data_ptr(i),

                    sizeof(MulLevelIndexWithDiffSize::LevelData));

          }

        }

        if (new_id != real_level_num) {

          assert(is_add == false);

          new_level_index.set_level_data(new_id++, 

                                       this_level_id, fid, offset, next_offset);

        }

        assert(new_id == real_level_num);



        // 鍔犲叆 hash

        // std::cout << " array_id=" << array_id

        //           << " vid=" << vid

        //           << std::endl;

        vid_to_mullevelIndex_->insert_hot_hash(vid, array_id);



        // test

        // new_level_index.print();



      } else if (old_level_num == HOT_LEVEL_NUM 

                 && real_level_num <= COLD_LEVEL_NUM) {

        // hot to cold

        VertexId_t array_id= INVALID_VERTEX_ID;

        char* ptr = vid_to_mullevelIndex_->

            get_new_level_index_ptr_by_vid_and_level_num(vid, COLD_LEVEL_NUM, 

                                                         array_id);

        // get a new hot-index

        MulLevelIndexWithDiffSize new_level_index 

            = MulLevelIndexWithDiffSize(ptr, HOT_LEVEL_NUM);

        new_level_index.init(COLD_LEVEL_NUM);

        // copy to hot_index

        int new_id = 0;

        for (int i = 0; i < old_level_num; i++) {

          if (level_index.get_fileID(i) != INVALID_File_ID) {

            memcpy(new_level_index.get_level_data_ptr(new_id++),

                    level_index.get_level_data_ptr(i),

                    sizeof(MulLevelIndexWithDiffSize::LevelData));

          }

        }

        // if (new_id != real_level_num) {

        //   assert(is_add == false);

        //   new_level_index.set_level_data(new_id++, 

        //                                this_level_id, fid, offset, next_offset);

        // }

        assert(new_id == real_level_num);



        // TODO: 鍔犻攣

        // 浠?hash 鍒犻櫎,骞跺洖鏀禷rray_id

        vid_to_mullevelIndex_->recycle_array_id_by_array_id(vid, old_array_id, 

                                                            HOT_LEVEL_NUM, 

                                                            true);

      } else {

        assert(is_add == true);

      }



      vertex_rwlocks_[vid].WriteUnlock();



      // test

      // {

      //   std::cout << "-------------------2222----------------" << std::endl;

      //   VertexId_t array_id= 0;

      //   int old_level_num = 0;

      //   char* ptr = vid_to_mullevelIndex_->

      //       get_level_index_ptr_by_vid(vid, old_level_num, array_id);

      //   MulLevelIndexWithDiffSize level_index 

      //       = MulLevelIndexWithDiffSize(ptr, old_level_num);

      //   level_index.print();

      // }



    }

#endif



/// @brief Read all information about the target edge, including property, 

///        from the given edge offset.

/// @param file 

/// @param edge 

/// @param it 

/// @param obj_offset: offset of edge

/// @param  

static void get_edge_frome_file(std::ifstream& file, Edge& edge,

                          uint32_t obj_offset, 

                          std::string& efile_path, 

                          size_t all_edge_num,

                          std::string* property) {

  uint32_t edge_body_size = sizeof(EdgeBody_t);



  std::ifstream p_file(efile_path + "_p", std::ios::binary);

  if(!p_file) {

      printf("Lost file: %s_p", (efile_path.c_str()));

      exit(-1);

  }



  file.seekg(obj_offset);



  // read edgebody

  EdgeBody_t edge_body;

  file.read(reinterpret_cast<char*>(&edge_body), sizeof(EdgeBody_t));

  EdgePropertyOffset_t prop_pointer_ = edge_body.get_prop_pointer();



  edge.set_destination(edge_body.get_dst());

  edge.set_sequence(edge_body.get_seq());

//   edge.set_prop_pointer(edge_body.prop_pointer_);

  edge.set_marker(edge_body.get_marker());



  // get property

  //    check if the object edge is last edge in the efile.


  //             + edge_body_size * all_edge_num;

  // if (obj_offset + edge_body_size < last_edge_end_offset) {

    // read next_edgebody

    EdgeBody_t next_edgebody;

    file.seekg(obj_offset + edge_body_size);

    file.read(reinterpret_cast<char*>(&next_edgebody), sizeof(EdgeBody_t));

    std::cout << "       next edge: ";

    next_edgebody.print();

    EdgePropertyOffset_t next_prop_pointer_ = next_edgebody.get_prop_pointer();

    

    uint32_t length = next_prop_pointer_ - prop_pointer_;

    if (length > 0) {

    //   char *buf = new char[length + 1];

    //   buf[length] = '\0';

    //   p_file.seekg(prop_pointer_);

    //   p_file.read(buf, length);

    //   property.append(buf);

    //   delete[] buf;

      

      property->resize(length);            // 璋冩暣杈撳嚭瀛楃涓茬殑澶у皬浠ュ绾虫枃浠跺唴瀹?
      p_file.seekg(prop_pointer_);

      p_file.read(&(*property)[0], length);  // 浠庢枃浠朵腑璇诲彇鎸囧畾鏁伴噺鐨勫瓧绗?
      edge.set_property(*property);

    }

  // } else {

  //   p_file.seekg(prop_pointer_);

  //   std::string temp;

  //   p_file >> temp;

  //   *property = std::move(temp);

  //   edge.set_property(*property);

  // }

  // edge.print(" debug: in get_edge_frome_file");



  p_file.close();

}





 static void print_ssTable(std::string path, int print_size=20) {

    std::cout << "\n---------------(read sst from file)----------------" << std::endl;

    std::cout << " print_size=" << print_size << std::endl;

    // std::string path = "./graphdata/level-1/4.sst";

    std::ifstream file(path, std::ios::binary);

    if(!file) {

        printf("Fail to open file %s\n", path.c_str());

        exit(-1);

    }

    std::cout << "open sst file: " << path << std::endl;



    // load head

    lsmgraph::Header header;

    int head_offset = -(HEADER_SIZE);

    file.seekg(head_offset, std::ios::end);

    file.read((char*)&header, sizeof(lsmgraph::Header));



    std::cout<< "Head: " << std::endl;

    std::cout << "  header.timeStamp:" << header.timeStamp << std::endl;

    std::cout << "  header.size:" << header.size << std::endl;

    std::cout << "  header.index_size:" << header.index_size << std::endl;

    std::cout << "  header.minKey:" << header.minKey << std::endl;

    std::cout << "  header.maxKey:" << header.maxKey << std::endl;





    // load index

    uint32_t index_pair_size = (sizeof(lsmgraph::VertexId_t) + 4);

    lsmgraph::VertexId_t srcId = UINT64_MAX;

    uint32_t body_offset = UINT32_MAX;





    file.seekg(header.size * sizeof(lsmgraph::EdgeBody_t), std::ios::beg);

    std::cout << "Index:" << std::endl;

    std::vector<lsmgraph::Index> index_list;

    for (int i = 1; i <= header.index_size && i < print_size; i++) {

        std::cout << "  index_" << i << ": ";

        lsmgraph::Index index;

        file.read((char*)&index, sizeof(lsmgraph::Index));

        index_list.push_back(index);

        std::cout << " type.size=" << sizeof(lsmgraph::Index)

                  << " srcId:" << index.key

                  << " body_offset:" << index.offset << std::endl;

    }





    // read edge including property

    std::cout << "Edge:" << std::endl;

    for (size_t i = 0; i < index_list.size() - 1 && i < print_size; i++) {

        uint32_t e_start = index_list[i].offset;

        uint32_t e_end = index_list[i+1].offset;

        std::cout << " src=" << index_list[i].key << std::endl;

        file.seekg(e_start, std::ios::beg);

        for (uint32_t adr = e_start; adr < e_end; adr += sizeof(lsmgraph::EdgeBody_t)) {

            std::string p;

            lsmgraph::Edge edge(index_list[i].key);

            get_edge_frome_file(file, edge, adr, path, header.size, &p);

            edge.print();

        }

    }



    std::cout << "---------------finish------------\n" << std::endl;



    file.close();

}

    bool IsClear() {

      return edge_ptr_ == 0;

    }



    void InsertInput0Fid(FileId_t fid) {

        input_0_fidset_.insert(fid);

    }



private:

    int e_file_fd;

    int p_file_fd;



    EdgeBody_t *edge_body_buffer_;

    uint64_t edge_ptr_ = 0;

    uint64_t edge_cnt_ = 0; // 璁板綍鏁翠釜鏂囦欢宸茬粡澶勭悊鐨刾roperty鐨剆ize,搴旇鏄娆″垎娈靛啓鍏ヤ箣鍜?


    Index *edge_index_buffer_;

    uint64_t index_cnt_ = 0;



    char *p_file_content_;

    EdgePropertyOffset_t p_ptr_ = 0;

    EdgePropertyOffset_t p_file_size_ = 0; // 璁板綍鏁翠釜鏂囦欢宸茬粡澶勭悊鐨刾roperty鐨剆ize,搴旇鏄娆″垎娈靛啓鍏ヤ箣鍜?



    VertexId_t cur_src_vtx_ = INVALID_VERTEX_ID;



    VertexId_t first_src_;

    uint64_t timestamp_;



    std::string path_;

    int level_;

    std::vector<std::vector<SSTableCache*>*>& fileMetaCache_; // Each level has some

    LevelIndex *vid_to_levelIndex_;

  #ifdef MMAP_LEVEL_INDEX

    MulLevelIndexSharedArray vid_to_mullevelIndex_;

  #elif defined(MMAP_DIFF_SIZE_LEVEL_INDEX)

    MulLevelIndexArrayWrapper *vid_to_mullevelIndex_;

  #elif defined(MMAP_COLD_HOT_LEVEL_INDEX)

    MulLevelIndexWrapper* vid_to_mullevelIndex_;

  #else

    MulLevelIndex *vid_to_mullevelIndex_; // vid to mullevel_index: v_num * 1

  #endif

    Futex *vertex_futexes_;

    RWLock_t *vertex_rwlocks_;

    Level_t *vertex_max_level_;

    FileId_t min_level_0_fid_;



    BufferManager& buffer_manager_;

    // std::mutex& tablecache_mutex_;

    std::vector<std::mutex*>& tablecache_mutex_;



    std::unordered_set<int> input_0_fidset_;



    VersionEdit& version_edit_;



    MaintenanceIOCounter* maintenance_io_ = nullptr;
    SSTDataManager& sstdata_manager_;



    auto CurSize() const -> size_t {

        // return SST_CAPACITY_RESERVE+HEADER_SIZE+ edge_cnt_*sizeof(EdgeBody_t) + index_cnt_*sizeof(Index);

        // 鑰冭檻鍝ㄥ叺

        return SST_CAPACITY_RESERVE+HEADER_SIZE+ (edge_cnt_+1)*sizeof(EdgeBody_t)

               + (index_cnt_+1)*sizeof(Index);

    }

};  // end SSTableWriter



class Compaction {

public:

  Compaction(std::vector<std::vector<SSTableCache*>*>& _fileMetaCache,

             std::string& _dataDir,

             uint64_t& _currentTime,

             std::mutex* level_0_mux_,

             VersionSet *l0_versionset,

             std::atomic<SequenceNumber_t>& global_version_id,

             SSTDataManager& sstdata_manager,

             DelRecordManage& del_record_manager,

             SuperVersion& sv)

                      : state(false),

                      fileMetaCache_(_fileMetaCache), 

                      dataDir(_dataDir), 

                      currentTime(_currentTime),

                      l0_versionset_(l0_versionset),

                      global_version_id_(global_version_id),

                      sv_(sv),

                      sstdata_manager_(sstdata_manager),

                      del_record_manager_(del_record_manager),

                      // tablecache_mutex_(level_0_mux_), // TODO: 杩欓噷搴旇姣忓眰涓€涓攣

                      buffer_manager(1, MAX_INDEX_NUM,        // max_indexBuffer_

                                     0, MAX_INDEX_NUM,        // indexBuffer

                                     1, BODY_BUFFER_SIZE,     // edgeBodyBuffer_

                                     1, PROPERTY_BUFFER_SIZE), // propertyBuffer_

                      large_job_(0),

                      max_job_num_(0){

    for (int level = 0; level < MAX_LEVEL; level++) {

      compact_pointer_[level] = MAX_GLOBAL_SEQ;

    }

    max_subcompactions_ = FLAGS_max_subcompactions;

    tablecache_mutex_.emplace_back(level_0_mux_);

    for (int i = 1; i < MAX_LEVEL; i++) {

      tablecache_mutex_.emplace_back(new std::mutex());

    }

    // std::cout << " fid=" << _vid_to_levelIndex[0].get_fileID() << std::endl;

  }



  void init (Futex *_vertex_futexes, LevelIndex *_vid_to_levelIndex,

             RWLock_t *_vertex_rwlocks,

             Level_t* _vertex_max_level,

          #ifdef MMAP_LEVEL_INDEX

             MulLevelIndexSharedArray& _vid_to_mullevelIndex){

          #elif defined(MMAP_DIFF_SIZE_LEVEL_INDEX)

             MulLevelIndexArrayWrapper* _vid_to_mullevelIndex){

          #elif defined(MMAP_COLD_HOT_LEVEL_INDEX)

             MulLevelIndexWrapper* _vid_to_mullevelIndex){

          #else

             MulLevelIndex *_vid_to_mullevelIndex) {

          #endif

    vertex_futexes = _vertex_futexes;

    vertex_rwlocks_ = _vertex_rwlocks;

    vertex_max_level_ = _vertex_max_level;

    vid_to_levelIndex = _vid_to_levelIndex;

    vid_to_mullevelIndex_ = _vid_to_mullevelIndex; // vid to mullevel_index: v_num * 1

  }



  bool GetState() {

    return state.load(std::memory_order_acquire);

  }



  bool SetState(bool old_state, bool new_state) {

    return state.compare_exchange_strong(old_state, new_state);

  }



  // Caller has completed terminal seal and drained scheduled work. Taking
  // the same state slot as normal compaction excludes a racing compactor.
  size_t ReleaseIdleBuffersAfterSeal() {
    if (!SetState(false, true)) {
      throw std::logic_error("cannot trim buffers during compaction");
    }
    try {
      const size_t released = buffer_manager.ReleaseIdleBuffers();
      SetState(true, false);
      return released;
    } catch (...) {
      SetState(true, false);
      throw;
    }
  }

  void DiagnosticBufferRanges(DiagnosticMemory& m) { buffer_manager.DiagnosticRanges(m); }
  void DumpBufferMemoryObjects(std::ostream& out) {
    buffer_manager.DumpMemoryObjects(out);
  }

  uint32_t LargeJob() const {

    return large_job_;

  }

  void SetMaintenanceCounters(MaintenanceIOCounters* io) { maintenance_io_ = io; }

  // Runs after every compaction cycle of MaybeScheduleCompaction, while this
  // compactor is still busy, so no other compaction can start meanwhile.
  void SetAfterCompactionHook(std::function<void()> hook) {
    after_compaction_hook_ = std::move(hook);
  }

  // Runs for every level -> level+1 step of BackgroundCompaction (a merge or a
  // whole-file move) with the src range it covers, before the step runs.
  void SetLevelStepHook(std::function<void(int, VertexId_t, VertexId_t)> hook) {
    level_step_hook_ = std::move(hook);
  }

  // Guards fileMetaCache_[level] against concurrent compaction bookkeeping.
  std::mutex* LevelMutex(int level) { return tablecache_mutex_[level]; }

  // Key ranges of the next `count` L1 files PickCompactioFile will take, in
  // pick order (wrapping past the last file). Read by --three_layer_trigger=ahead
  // from the compactor's slot, so no compaction moves the pointer meanwhile.
  std::vector<std::pair<VertexId_t, VertexId_t>> NextL1Ranges(size_t count);
  SequenceNumber_t L1CompactPointer() const { return compact_pointer_[1]; }

  // L1->L2 steps, how many only relabelled their files (no L2 overlap), and
  // the L2 files the others rewrote.
  struct L1StepStats {
    uint64_t steps = 0, direct_moves = 0, l2_input_files = 0;
    uint64_t l2_steps = 0, l2_direct_moves = 0;  // L2->L3
    uint64_t overlap_picks = 0;                  // --compaction_pick=overlap, all levels
    uint64_t parallel_range_skips = 0;           // extra tasks dropped: range already taken
  };
  L1StepStats GetL1StepStats() const { return l1_step_stats_; }

  uint64_t GetCompletedCompactionCount() const {
    return completed_compaction_count_.load(std::memory_order_relaxed);
  }

  uint64_t GetCompletedCompactionTimeUs() const {
    return completed_compaction_time_us_.load(std::memory_order_relaxed);
  }



  ~Compaction() {

    RealRemoveFile(); // ToDo: 搴旇鑰冭檻璇诲畬鎴愭椂锛屽強鏃跺垹闄わ紝鑰屼笉鏄瓑鍒版渶鍚庝竴璧峰垹

    for (int i = 1; i < MAX_LEVEL; i++) {

      delete tablecache_mutex_[i];

    }



#ifdef WRITE_STALL_TEST

    std::cout << "~Compaction" << std::endl;

    // Get current system time

    auto now = std::chrono::system_clock::now();

    std::time_t now_c = std::chrono::system_clock::to_time_t(now);

    std::tm* now_tm = std::localtime(&now_c);

    // Format time as string

    char filename[100];

    std::strftime(filename, sizeof(filename), "timings_%Y%m%d_%H%M%S.filenum_microseconds", now_tm);



    // Write timings to a file

    std::ofstream outFile(filename);

    if (outFile.is_open()) {

        for (const auto& [fnum, time] : timings) {

            outFile << fnum << "\t" << time << std::endl;

        }

        outFile.close();

    } else {

        std::cerr << "Unable to open file for writing." << std::endl;

    }

    std::cout << " write to: " << filename << std::endl;

#endif

  }



  bool PickCompactioFile(const int level, const bool is_grow);

  void GetRange(const std::vector<SSTableCache*>& inputs,

                VertexId_t& smallest, VertexId_t& largest);

  void GetRange2(const std::vector<SSTableCache*>& inputs1,

                  const std::vector<SSTableCache*>& inputs2,

                  VertexId_t& smallest, VertexId_t& largest);

  void GetOverlappingInputs(const int level, const VertexId_t begin,

                            const VertexId_t end,

                            std::vector<SSTableCache*>* inputs);

  void SetupOtherInputs(const int pre_level, const bool is_grow);

  void BackgroundCompaction();
  void ForceCompactL0();  // Compact L0 regardless of threshold

  void RemoveCache(const int level, const int inputs_index, bool free_space=true);

  void RemoveFile();

  void RealRemoveFile();

  void DirectAdjustLevel(const int level);

  void UpdataLevelIndex(SSTableCache* it, const int level);

  void GenSubcompactionBoundaries(std::vector<WayAnchor>& all_wayAnchors,

                                  std::vector<VertexId_t>& boundaries);

  void PreCompaction(const int level, std::vector<Way>& ways);



  // 鍏蜂綋鍘嬬缉绛栫暐

  void DoCompactionWork_all_priorty(const int level, std::vector<Way>& ways);

  void ProcessCompactionWork(const int level, 

                             const int inputs_0_size, 

                             const int inputs_1_size,

                             std::vector<EdgeRecord>& edge_cache,

                             std::vector<Way>& ways);

  void DoSubCompactionWork(const int level);

  void DoCompactionWorkTwoWay(const int level,

                              const int inputs_0_size,

                              const int inputs_1_size,

                              std::vector<EdgeRecord>& edge_cache,

                              std::vector<Way>& ways, MaintenanceIOJob* io_job);

  void DoGeneralCompactionWork(const int level);

  void ProcessMultiWaysCompaction(std::vector<Way>& ways, const int level);

  void ProcessMultiWaysCompactionOpt(const int level,

                                     std::vector<WayAnchor>& all_wayAnchors,

                                     int anchor_begin,

                                     int anchor_end);



  void MaybeScheduleCompaction();



  void BottomCompactionWork(const int level,

                              const int inputs_0_size,

                              const int inputs_1_size,

                              std::vector<EdgeRecord>& edge_cache,

                              std::vector<Way>& ways, MaintenanceIOJob* io_job);



private:

  std::vector<std::vector<SSTableCache*>*>& fileMetaCache_; // Each level has some

  LevelIndex *vid_to_levelIndex;

  #ifdef MMAP_LEVEL_INDEX

    MulLevelIndexSharedArray vid_to_mullevelIndex_;

  #elif defined(MMAP_DIFF_SIZE_LEVEL_INDEX)

    MulLevelIndexArrayWrapper *vid_to_mullevelIndex_;

  #elif defined(MMAP_COLD_HOT_LEVEL_INDEX)

    MulLevelIndexWrapper* vid_to_mullevelIndex_;

  #else

    MulLevelIndex *vid_to_mullevelIndex_; // vid to mullevel_index: v_num * 1

  #endif

  Futex *vertex_futexes;

  RWLock_t *vertex_rwlocks_;

  Level_t *vertex_max_level_;

  FileId_t min_level_0_fid_;

  std::string& dataDir;

  uint64_t& currentTime;

  SequenceNumber_t MAX_GLOBAL_SEQ = std::numeric_limits<SequenceNumber_t>::max();

  std::vector<Way> ways;

  std::vector<EdgeRecord> edge_cache;

  int cache_max_size = 0;

  BufferManager buffer_manager;

  uint32_t max_subcompactions_;

  // std::mutex& tablecache_mutex_;  // ToDo: 鏀规垚鏉ユ簮浜巑ain浼犺繃鏉ョ殑鍙傛暟銆?
  std::vector<std::mutex*> tablecache_mutex_;

  std::function<void()> after_compaction_hook_;
  std::function<void(int, VertexId_t, VertexId_t)> level_step_hook_;

  std::set<FileId_t> merged_fids_[2];

  grape::BlockingQueue<FileId_t> delete_fids_set_;

  std::vector<SSTableCache*> delete_filemeta_set_;

  // Each compaction reads inputs from "level_" and "level_+1"

  std::vector<SSTableCache*> inputs_[2];  // The two sets of inputs

  // Per-level key at which the next compaction at that level should start.

  // Either an empty string, or a valid InternalKey.

  SequenceNumber_t compact_pointer_[MAX_LEVEL];
  L1StepStats l1_step_stats_;  // compactor thread writes; read once the writes end
  uint64_t l1_pick_turn_ = 0;  // --compaction_pick_l1_every
  // The file of level with the most next-level data in its key range, or null
  // to use the pointer (--compaction_pick=pointer, an L1 turn that keeps the
  // pointer, or no overlap at all).
  SSTableCache* OverlapPick(const int level);
  friend struct WholeFileCompactionTestAccess;

  VertexId_t last_merge_max_key_ = 0;

  std::atomic<bool> state;

  std::atomic<uint64_t> completed_compaction_count_{0};

  std::atomic<uint64_t> completed_compaction_time_us_{0};

  VersionSet *l0_versionset_;

  std::atomic<SequenceNumber_t>& global_version_id_;



  VersionEdit version_edit_;

  MaintenanceIOCounters* maintenance_io_ = nullptr;
  SSTDataManager& sstdata_manager_;

  DelRecordManage& del_record_manager_;

  SuperVersion& sv_;



  std::atomic<uint32_t> large_job_;

  std::atomic<uint32_t> max_job_num_;



#ifdef WRITE_STALL_TEST

  std::vector<std::pair<uint32_t, double>> timings;

#endif

};



} // lsmgraph namespace
