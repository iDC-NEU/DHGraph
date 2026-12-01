#include "bucket_merge.h"
#include "core/bucket_point_index.h"
#include "core/file_error.h"
#include <optional>
#include <string>

#include "core/DataStructs.h"
#include "core/graph/edge.h"

#include <algorithm>
#include <array>
#include <cerrno>
#include <cstdio>
#include <cstring>
#include <filesystem>
#include <limits>
#include <memory>
#include <stdexcept>
#include <system_error>
#include <vector>
#include <unistd.h>

namespace lsmgraph::bucket_merge {
namespace {

constexpr size_t kBlock = 64 * 1024;
constexpr size_t kMinWindow = 4096;
// Three output stdio buffers, the index-copy block, and fixed writer / path
// bookkeeping. Per input allow three bounded windows plus both path strings,
// the cursor, heap slot and allocator overhead (Linux paths are <= PATH_MAX).
constexpr size_t kWriterBytes = 6 * kBlock;
constexpr size_t kCursorOverhead = 16 * 1024;
constexpr uint64_t kMaxBodyOffset = std::numeric_limits<EdgeOffset_t>::max();
constexpr uint64_t kMaxPropertyOffset = (uint64_t{1} << 31) - 1;

class File {
public:
    File(const std::string& path, const char* mode) : fp_(std::fopen(path.c_str(), mode)), path_(path) {
        if (!fp_) Fail("open bucket SST");
    }
    File(const File&) = delete;
    File& operator=(const File&) = delete;
    ~File() { if (fp_) std::fclose(fp_); }
    FILE* get() const { return fp_; }

    void Write(const void* data, size_t size) {
        errno = 0;
        if (fwrite_unlocked(data, 1, size, fp_) != size) Fail("write bucket SST");
    }
    void Rewind() {
        errno = 0;
        if (std::fflush(fp_) || fseeko(fp_, 0, SEEK_SET)) Fail("seek bucket SST");
    }
    void Close() {
        FILE* fp = fp_;
        fp_ = nullptr;
        errno = 0;
        if (std::fclose(fp)) Fail("close bucket SST");
    }
private:
    [[noreturn]] void Fail(const char* operation) const {
        const int error = errno ? errno : EIO;
        lsmgraph::ThrowFileError(operation, path_, error);
    }
    FILE* fp_;
    std::string path_;
};

// Keep file descriptors bounded as well: one open per sequential refill,
// independent of the number of runs. The data and index live in the same SST.
void ReadAt(const std::string& path, uint64_t offset, void* dest, size_t size) {
    File file(path, "rb");
    auto* out = static_cast<char*>(dest);
    while (size) {
        const auto n = pread(fileno(file.get()), out, size, static_cast<off_t>(offset));
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) throw std::runtime_error("short read in bucket SST: " + path);
        out += n;
        size -= n;
        offset += n;
    }
}

template<class T>
class Window {
public:
    Window(const std::string& path, uint64_t base, uint64_t count, size_t bytes)
        : path_(path), base_(base), count_(count), data_(bytes / sizeof(T)) {}

    const T* At(uint64_t pos) {
        if (pos >= end_ || pos < begin_) {
            if (pos >= count_) throw std::runtime_error("invalid bucket SST offset in " + path_);
            begin_ = pos;
            end_ = pos + std::min<uint64_t>(data_.size(), count_ - pos);
            ReadAt(path_, base_ + pos * sizeof(T), data_.data(), (end_ - pos) * sizeof(T));
        }
        return data_.data() + (pos - begin_);
    }
    uint64_t end() const { return end_; }

private:
    const std::string& path_;
    uint64_t base_, count_, begin_ = 0, end_ = 0;
    std::vector<T> data_;
};

Header ReadHeader(const std::string& path) {
    Header h;
    ReadAt(path, 0, &h, sizeof(h));
    if (!h.size || !h.index_size || h.size - 1 > kMaxBodyOffset / sizeof(EdgeBody_t))
        throw std::runtime_error("invalid bucket SST header: " + path);
    return h;
}

class Cursor {
    std::string path_, prop_path_;
    Header header_;
    uint64_t property_bytes_;
    Window<EdgeBody_t> bodies_;
    Window<Index> indexes_;
    Window<char> properties_;
    uint64_t pos_ = 0, index_ = 0, src_end_ = 0;

    void LoadSource() {
        const Index entry = *indexes_.At(index_++);
        const uint64_t end = indexes_.At(index_)->offset;
        if (entry.offset != pos_ * sizeof(EdgeBody_t) || end % sizeof(EdgeBody_t) ||
            end <= entry.offset || end / sizeof(EdgeBody_t) >= header_.size)
            throw std::runtime_error("invalid source range in " + path_);
        src = entry.key;
        src_end_ = end / sizeof(EdgeBody_t);
    }

public:
    Cursor(std::string path, size_t ordinal, size_t window)
        : path_(std::move(path)), prop_path_(path_ + "_p"), header_(ReadHeader(path_)),
          property_bytes_(std::filesystem::file_size(prop_path_)),
          bodies_(path_, sizeof(Header), header_.size, window),
          indexes_(path_, sizeof(Header) + header_.size * sizeof(EdgeBody_t),
                   header_.index_size, window),
          properties_(prop_path_, 0, property_bytes_, window), rank(ordinal) {
        if (Valid()) {
            LoadSource();
            body = *bodies_.At(0);
        }
    }

    const size_t rank;
    VertexId_t src = 0;
    EdgeBody_t body;
    bool Valid() const { return pos_ + 1 < header_.size; }
    uint64_t InputBytes() const {
        return sizeof(Header) + header_.size * sizeof(EdgeBody_t) +
               header_.index_size * sizeof(Index) + property_bytes_;
    }

    void Advance() {
        ++pos_;
        if (Valid()) {
            if (pos_ == src_end_) LoadSource();
            body = *bodies_.At(pos_);
        }
    }

    size_t PropertyLength() {
        const auto begin = body.get_prop_pointer();
        const auto end = bodies_.At(pos_ + 1)->get_prop_pointer();
        if (end < begin || end > property_bytes_)
            throw std::runtime_error("invalid property range in " + path_);
        return end - begin;
    }
    void CopyProperty(File& out, size_t length) {
        uint64_t p = body.get_prop_pointer();
        while (length) {
            const char* data = properties_.At(p);
            const size_t n = std::min<uint64_t>(length, properties_.end() - p);
            out.Write(data, n);
            length -= n;
            p += n;
        }
    }
};

bool After(const Cursor* a, const Cursor* b) {
    if (a->src != b->src) return a->src > b->src;
    if (a->body.get_dst() != b->body.get_dst()) return a->body.get_dst() > b->body.get_dst();
    if (a->body.get_seq() != b->body.get_seq()) return a->body.get_seq() < b->body.get_seq();
    return a->rank < b->rank;  // Later captured file wins a duplicate sequence.
}

class Writer {
    Header header_;
    uint64_t prop_bytes_ = 0;
    std::array<char, kBlock> eb_, pb_, ib_;
    File edges_, props_, index_;
    // The 4 KiB optional stream fits the spare block in kWriterBytes.
    std::array<char, kMinWindow> fb_;
    std::optional<File> fences_;

public:
    Writer(const std::string& path, uint64_t fid, bool point_fences)
        : edges_(path, "wb"), props_(path + "_p", "wb"), index_(path + ".idx", "w+b") {
        // The transient index lives on the DB device, also on error or crash.
        if (::unlink((path + ".idx").c_str())) throw std::runtime_error("unlinking temporary bucket index");
        if (setvbuf(edges_.get(), eb_.data(), _IOFBF, eb_.size()) ||
            setvbuf(props_.get(), pb_.data(), _IOFBF, pb_.size()) ||
            setvbuf(index_.get(), ib_.data(), _IOFBF, ib_.size()))
            throw std::runtime_error("buffering bucket SST failed");
        if (point_fences) {
            const std::string tmp = path + ".fences";
            fences_.emplace(tmp,"w+b");
            if (::unlink(tmp.c_str()) || setvbuf(fences_->get(),fb_.data(),_IOFBF,fb_.size()))
                throw std::runtime_error("initializing temporary bucket point index");
        }
        header_.timeStamp = fid;
        edges_.Write(&header_, sizeof(header_));
    }
    void Append(Cursor& row) {
        const uint64_t offset = header_.size * sizeof(EdgeBody_t);
        const size_t length = row.PropertyLength();
        if (offset + sizeof(EdgeBody_t) > kMaxBodyOffset || prop_bytes_ + length > kMaxPropertyOffset)
            throw std::overflow_error("bucket SST exceeds its on-disk offset range");
        if (!header_.index_size || row.src != header_.maxKey) {
            const Index entry(row.src, static_cast<EdgeOffset_t>(offset));
            index_.Write(&entry, sizeof(entry));
            if (!header_.index_size) header_.minKey = row.src;
            header_.maxKey = row.src;
            ++header_.index_size;
        }
        auto body = row.body;
        // set_prop_pointer also clears the packed marker bit.
        body.set_prop_pointer(static_cast<EdgePropertyOffset_t>(prop_bytes_));
        body.set_marker(row.body.get_marker());
        if (fences_ && header_.size % bucket_point::stride == 0) {
            const VertexId_t dst = body.get_dst();
            fences_->Write(&dst,sizeof(dst));
        }
        edges_.Write(&body, sizeof(body));
        row.CopyProperty(props_, length);
        prop_bytes_ += length;
        ++header_.size;
    }
    uint64_t Finish() {
        const uint64_t count = header_.size;
        // Index keys are full-width; the EdgeBody destination is packed to 48 bits.
        const Index sentinel(std::numeric_limits<VertexId_t>::max(),
                             static_cast<EdgeOffset_t>(count * sizeof(EdgeBody_t)));
        const EdgeBody_t tail(INVALID_VERTEX_ID, 0, static_cast<EdgePropertyOffset_t>(prop_bytes_), false);
        edges_.Write(&tail, sizeof(tail));
        index_.Write(&sentinel, sizeof(sentinel));
        index_.Rewind();
        std::array<char, kBlock> block;
        for (size_t n; (n = std::fread(block.data(), 1, block.size(), index_.get())) != 0;)
            edges_.Write(block.data(), n);
        if (std::ferror(index_.get())) throw std::runtime_error("reading temporary bucket index");
        ++header_.size;
        if (fences_) {
            bucket_point::Header h{bucket_point::signature,bucket_point::samples(count)};
            edges_.Write(&h,sizeof(h));
            fences_->Rewind();
            for (size_t n; (n=std::fread(block.data(),1,block.size(),fences_->get())) != 0;)
                edges_.Write(block.data(),n);
            if (std::ferror(fences_->get())) throw std::runtime_error("reading temporary bucket point index");
        }
        ++header_.index_size;
        edges_.Rewind();
        edges_.Write(&header_, sizeof(header_));
        props_.Close();
        edges_.Close();
        return count;
    }
};

class ScratchDirectory {
public:
    explicit ScratchDirectory(const std::string& dst) : path(dst + ".merge-XXXXXX") {
        if (!mkdtemp(path.data())) throw std::system_error(errno, std::generic_category(), path);
    }
    ~ScratchDirectory() {
        std::error_code ignored;
        std::filesystem::remove_all(path, ignored);
    }
    std::string Run(size_t pass, size_t i) const {
        return path + "/" + std::to_string(pass) + "-" + std::to_string(i);
    }
    std::string path;
};

// Writes the merged group into outs[0..]; a row whose source reaches
// split[j] starts outs[j + 1]. Only one writer is open at a time, so the
// writer reservation is the same as for a single output.
uint64_t MergeGroup(const std::function<std::string(size_t)>& path, size_t first, size_t count,
                    const std::vector<std::string>& outs, const std::vector<uint64_t>& fids,
                    const std::vector<VertexId_t>& split, SequenceNumber_t cut,
                    size_t budget, bool original, bool point_fences, Result& result,
                    std::vector<uint64_t>* per_output) {
    const size_t available = (budget - kWriterBytes) / count - kCursorOverhead;
    const size_t window = std::min(kBlock, (available / 3 / kMinWindow) * kMinWindow);
    result.peak_reserved = std::max(result.peak_reserved,
        kWriterBytes + count * (kCursorOverhead + 3 * window));

    std::vector<std::unique_ptr<Cursor>> inputs;
    std::vector<Cursor*> heap;
    inputs.reserve(count);
    heap.reserve(count);
    for (size_t i = 0; i < count; ++i) {
        auto cursor = std::make_unique<Cursor>(path(first + i), i, window);
        if (original) result.input_bytes += cursor->InputBytes();
        if (cursor->Valid()) heap.push_back(cursor.get());
        inputs.push_back(std::move(cursor));
    }
    std::make_heap(heap.begin(), heap.end(), After);
    size_t part = 0;
    uint64_t written = 0;
    std::optional<Writer> writer;
    writer.emplace(outs[0], fids[0], point_fences);
    const auto finish = [&] {
        const uint64_t n = writer->Finish();
        written += n;
        if (per_output) per_output->push_back(n);
        writer.reset();
    };
    VertexId_t last_src = INVALID_VERTEX_ID, last_dst = INVALID_VERTEX_ID;
    SequenceNumber_t last_seq = 0;
    bool kept_boundary = false;
    while (!heap.empty()) {
        std::pop_heap(heap.begin(), heap.end(), After);
        auto* row = heap.back();
        heap.pop_back();
        do {
            const auto dst = row->body.get_dst();
            const auto seq = row->body.get_seq();
            const bool first_key = row->src != last_src || dst != last_dst;
            if (first_key) kept_boundary = false;
            if ((first_key || seq != last_seq) && !kept_boundary) {
                while (part < split.size() && row->src >= split[part]) {
                    finish();
                    ++part;
                    writer.emplace(outs[part], fids[part], point_fences);
                }
                writer->Append(*row);
                if (seq <= cut) kept_boundary = true;
            }
            last_src = row->src;
            last_dst = dst;
            last_seq = seq;
            row->Advance();
        } while (row->Valid() && (heap.empty() || !After(row, heap.front())));
        if (row->Valid()) {
            heap.push_back(row);
            std::push_heap(heap.begin(), heap.end(), After);
        }
    }
    finish();
    // Destinations past the last row stay valid (empty) files.
    while (part + 1 < outs.size()) {
        ++part;
        writer.emplace(outs[part], fids[part], point_fences);
        finish();
    }
    return written;
}

}  // namespace

Result MergeInto(size_t count, const std::function<std::string(size_t)>& input_path,
                 const std::vector<std::string>& destinations,
                 const std::vector<uint64_t>& fids,
                 const std::vector<VertexId_t>& split, SequenceNumber_t cut,
                 size_t budget, bool point_fences) {
    if (count < 1 || budget < kMinWorkerBytes || destinations.empty() ||
        fids.size() != destinations.size() || split.size() + 1 != destinations.size())
        throw std::invalid_argument("invalid bucket merge arguments");
    for (size_t i = 1; i < split.size(); ++i)
        if (split[i - 1] >= split[i]) throw std::invalid_argument("bucket merge split sources must ascend");
    const size_t fan_in = (budget - kWriterBytes) / (kCursorOverhead + 3 * kMinWindow);
    ScratchDirectory scratch(destinations.front());
    Result result;
    const std::vector<VertexId_t> no_split;
    for (size_t pass = 0;; ++pass) {
        auto path = [&](size_t i) { return pass ? scratch.Run(pass - 1, i) : input_path(i); };
        const auto remove_spent = [&](size_t first, size_t n) {
            if (!pass) return;
            for (size_t i = first; i < first + n; ++i) {
                const auto spent = path(i);
                std::filesystem::remove(spent);
                std::filesystem::remove(spent + "_p");
            }
        };
        if (count <= fan_in) {
            // Final group: write every destination inside the scratch directory,
            // then move them into place.
            std::vector<std::string> outs;
            for (size_t j = 0; j < destinations.size(); ++j)
                outs.push_back(scratch.Run(pass, 0) + (j ? "-" + std::to_string(j) : ""));
            result.output_counts.clear();
            result.output_edges = MergeGroup(path, 0, count, outs, fids, split, cut, budget, !pass,
                                             point_fences, result, &result.output_counts);
            remove_spent(0, count);
            ++result.passes;
            size_t moved = 0;
            try {
                for (; moved < outs.size(); ++moved) {
                    std::filesystem::rename(outs[moved] + "_p", destinations[moved] + "_p");
                    try {
                        std::filesystem::rename(outs[moved], destinations[moved]);
                    } catch (...) {
                        ::unlink((destinations[moved] + "_p").c_str());
                        throw;
                    }
                }
            } catch (...) {
                for (size_t j = 0; j < moved; ++j) {
                    ::unlink(destinations[j].c_str());
                    ::unlink((destinations[j] + "_p").c_str());
                }
                throw;
            }
            return result;
        }
        size_t groups = 0;
        for (size_t first = 0; first < count; first += fan_in) {
            const size_t n = std::min(fan_in, count - first);
            const std::vector<std::string> out{scratch.Run(pass, groups++)};
            const std::vector<uint64_t> fid{fids.front()};
            result.output_edges = MergeGroup(path, first, n, out, fid, no_split, cut, budget, !pass,
                                             false, result, nullptr);
            remove_spent(first, n);
        }
        ++result.passes;
        count = groups;
    }
}

Result Merge(size_t count, const std::function<std::string(size_t)>& input_path,
             const std::string& destination, uint64_t fid, SequenceNumber_t cut, size_t budget, bool point_fences) {
    if (count < 2 || budget < kMinWorkerBytes) throw std::invalid_argument("invalid bucket merge budget");
    return MergeInto(count, input_path, {destination}, {fid}, {}, cut, budget, point_fences);
}

}  // namespace lsmgraph::bucket_merge
