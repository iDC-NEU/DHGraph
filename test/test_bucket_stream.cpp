#include "src/bucket_merge.h"
#include "core/bucket_point_index.h"
#include "core/DataStructs.h"
#include "core/graph/edge.h"
#include <filesystem>
#include <fstream>
#include <iostream>
#include <map>
#include <tuple>
#include <unistd.h>

using namespace lsmgraph;
namespace fs = std::filesystem;

namespace {
struct Row {
    VertexId_t src, dst;
    SequenceNumber_t seq;
    bool marker;
    std::string prop;
};

void WriteFixture(const std::string& path, uint64_t fid, const std::vector<Row>& rows) {
    std::vector<Index> index;
    std::ofstream data(path, std::ios::binary), props(path + "_p", std::ios::binary);
    data.exceptions(std::ios::failbit | std::ios::badbit);
    props.exceptions(std::ios::failbit | std::ios::badbit);
    Header h;
    h.timeStamp = fid;
    data.write(reinterpret_cast<const char*>(&h), sizeof(h));
    uint32_t property_offset = 0;
    for (size_t i = 0; i < rows.size(); ++i) {
        const auto& r = rows[i];
        if (index.empty() || index.back().key != r.src)
            index.emplace_back(r.src, i * sizeof(EdgeBody_t));
        EdgeBody_t body(r.dst, r.seq, property_offset, r.marker);
        data.write(reinterpret_cast<const char*>(&body), sizeof(body));
        props.write(r.prop.data(), r.prop.size());
        property_offset += r.prop.size();
    }
    h.size = rows.size() + 1;
    h.index_size = index.size() + 1;
    h.minKey = rows.front().src;
    h.maxKey = rows.back().src;
    EdgeBody_t tail(INVALID_VERTEX_ID, 0, property_offset, false);
    index.emplace_back(std::numeric_limits<VertexId_t>::max(), rows.size() * sizeof(EdgeBody_t));
    data.write(reinterpret_cast<const char*>(&tail), sizeof(tail));
    data.write(reinterpret_cast<const char*>(index.data()), sizeof(Index) * index.size());
    data.seekp(0);
    data.write(reinterpret_cast<const char*>(&h), sizeof(h));
}

std::string Contents(const std::string& file) {
    std::ifstream in(file, std::ios::binary);
    return {std::istreambuf_iterator<char>(in), std::istreambuf_iterator<char>()};
}

void Test(const fs::path& root) {
    const auto input = [&](size_t i) { return (root / ("input-" + std::to_string(i))).string(); };
    using Key = std::pair<VertexId_t, VertexId_t>;
    std::map<Key, std::map<SequenceNumber_t, Row, std::greater<SequenceNumber_t>>> reference;
    constexpr size_t files = 41;
    for (size_t i = 0; i < files; ++i) {
        std::vector<Row> rows;
        for (VertexId_t d = 0; d < 640; ++d) {
            const auto src = d < 600 ? 7 : 10 + (d - 600);
            const auto dst = d + (d % 2 ? 0 : i * 2000);
            // Duplicate sequences straddle merge groups, including tombstones.
            const auto seq = static_cast<SequenceNumber_t>(i / 2);
            const bool deleted = (i + d) % 11 == 0;
            std::string prop = deleted ? "" : std::to_string(i) + "/" + std::to_string(d);
            if (i == 40 && d == 3) { prop.assign(150000, 'x'); prop[64000] = '\0'; }
            rows.push_back({src, dst, seq, deleted, prop});
            reference[{src, dst}][seq] = rows.back();
        }
        std::sort(rows.begin(), rows.end(), [](const Row& a, const Row& b) {
            return std::tie(a.src, a.dst) < std::tie(b.src, b.dst);
        });
        WriteFixture(input(i), i, rows);
    }
    constexpr uint64_t fid = 78;
    for (SequenceNumber_t cut : {SequenceNumber_t(9), std::numeric_limits<SequenceNumber_t>::max()}) {
        std::vector<Row> expected;
        for (const auto& entry : reference) {
            for (const auto& version : entry.second) {
                expected.push_back(version.second);
                if (version.first <= cut) break;
            }
        }
        const auto oracle = (root / "reference").string();
        WriteFixture(oracle, fid, expected);
        for (size_t mib : {1, 64}) {
            const size_t limit = mib << 20;
            const auto out = (root / ("merge-" + std::to_string(mib) + "-" + std::to_string(cut))).string();
            const auto result = bucket_merge::Merge(files, input, out, fid, cut, limit);
            if (result.output_edges != expected.size() || result.peak_reserved > limit ||
                result.passes != (mib == 1 ? 2 : 1) ||
                Contents(out) != Contents(oracle) || Contents(out + "_p") != Contents(oracle + "_p"))
                throw std::runtime_error("streamed SST differs from independent ordered record oracle");
            const auto indexed = out + "-indexed";
            auto with_fences = bucket_merge::Merge(files, input, indexed, fid, cut, limit, true);
            const auto legacy_bytes = Contents(oracle);
            if (with_fences.peak_reserved > limit || Contents(indexed).compare(0,legacy_bytes.size(),legacy_bytes) ||
                Contents(indexed+"_p") != Contents(oracle+"_p"))
                throw std::runtime_error("optional point index changed original records");
            std::ifstream f(indexed,std::ios::binary); f.seekg(legacy_bytes.size());
            const auto samples = bucket_point::Read(f,expected.size());
            if (samples.size()!=bucket_point::samples(expected.size())) throw std::runtime_error("missing point samples");
            for (size_t i=0; i<samples.size(); ++i)
                if (samples[i] != expected[i*bucket_point::stride].dst) throw std::runtime_error("incorrect sample");
            for (size_t first=0; first<expected.size();) {
                size_t end=first+1;
                while(end<expected.size() && expected[end].src==expected[first].src) ++end;
                auto start=expected.begin()+first, stop=expected.begin()+end;
                auto less=[](const Row& row,VertexId_t k) { return row.dst<k; };
                for (size_t i=first;i<end;++i) for (auto key:{expected[i].dst,expected[i].dst+1}) {
                    const auto [lo,hi]=bucket_point::Range(samples,first,end-first,key);
                    if (std::lower_bound(start+lo,start+hi,key,less)!=std::lower_bound(start,stop,key,less))
                        throw std::runtime_error("bucket fence changed exact lower bound or newest version");
                }
                first=end;
            }
            // Source split: each piece equals the oracle restricted to its
            // source range (src 7 alone, [10, 30), [30, max)).
            const std::vector<VertexId_t> split{10, 30};
            std::vector<std::string> pieces;
            std::vector<uint64_t> piece_fids;
            for (size_t j = 0; j <= split.size(); ++j) {
                pieces.push_back(out + "-piece-" + std::to_string(j));
                piece_fids.push_back(200 + j);
            }
            const auto cut_result = bucket_merge::MergeInto(files, input, pieces, piece_fids, split, cut, limit);
            if (cut_result.peak_reserved > limit || cut_result.output_counts.size() != pieces.size() ||
                cut_result.output_edges != expected.size())
                throw std::runtime_error("split merge reported wrong outputs");
            for (size_t j = 0; j < pieces.size(); ++j) {
                const VertexId_t lo = j ? split[j - 1] : 0;
                const VertexId_t hi = j < split.size() ? split[j] : std::numeric_limits<VertexId_t>::max();
                std::vector<Row> subset;
                for (const auto& r : expected) if (r.src >= lo && r.src < hi) subset.push_back(r);
                const auto piece_oracle = oracle + "-piece-" + std::to_string(j);
                WriteFixture(piece_oracle, piece_fids[j], subset);
                if (cut_result.output_counts[j] != subset.size() ||
                    Contents(pieces[j]) != Contents(piece_oracle) ||
                    Contents(pieces[j] + "_p") != Contents(piece_oracle + "_p"))
                    throw std::runtime_error("split merge piece differs from the oracle's source range");
            }
            std::cout << "files=" << files << " budget=" << limit << " reserved=" << result.peak_reserved
                      << " passes=" << result.passes << " checked_records=" << expected.size() << '\n';
        }
    }
    fs::resize_file(input(files - 1) + "_p", 1);
    const auto out = (root / "failed").string();
    try {
        bucket_merge::Merge(files, input, out, fid, 9, 1u << 20);
        throw std::logic_error("truncated input accepted");
    } catch (const std::runtime_error&) {
        if (fs::exists(out) || fs::exists(out + "_p")) throw std::logic_error("partial output published");
    }
}
}  // namespace

int main() {
    const auto root = fs::temp_directory_path() / ("bucket-stream-" + std::to_string(getpid()));
    fs::create_directory(root);
    try {
        Test(root);
        fs::remove_all(root);
        std::cout << "bucket-stream PASS\n";
    } catch (const std::exception& e) {
        std::cerr << e.what() << " fixture=" << root << '\n';
        return 1;
    }
}
