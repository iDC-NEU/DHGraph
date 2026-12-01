#pragma once

#include <array>
#include <cstdint>
#include <iomanip>
#include <ostream>
#include <stdexcept>
#include <string>

namespace lsmgraph {

// Metadata-only accounting. "Records" includes indexed historical versions;
// it does not mean unique live edges, file bytes, page reads, or device I/O.
struct SmallVertexLayerStats {
  static constexpr unsigned kLevels = 4;
  struct Group {
    uint64_t vertices = 0;
    uint64_t records = 0;
    std::array<uint64_t, kLevels> level_records{};
    void Add(const std::array<uint64_t, kLevels>& values) {
      ++vertices;
      for (unsigned i = 0; i < kLevels; ++i) {
        records += values[i];
        level_records[i] += values[i];
      }
    }
  };
  uint64_t total_vertices = 0, small_vertices = 0, large_vertices = 0;
  uint64_t nonempty_small_vertices = 0, indexed_records = 0;
  uint64_t effective_ranges = 0, allocated_slots = 0;
  uint64_t l0_files = 0;
  std::array<uint64_t, kLevels> sst_files{};
  std::array<Group, kLevels + 1> by_count{};
  std::array<Group, 1u << kLevels> by_mask{};

  void AddLarge() { ++total_vertices; ++large_vertices; }
  void AddSmall(unsigned mask, const std::array<uint64_t, kLevels>& records,
                unsigned slots) {
    if (mask >= by_mask.size() || slots > kLevels)
      throw std::runtime_error("invalid small-vertex layer summary");
    unsigned count = 0;
    uint64_t total = 0;
    for (unsigned i = 0; i < kLevels; ++i) {
      const bool present = (mask & (1u << i)) != 0;
      if (present != (records[i] != 0))
        throw std::runtime_error("layer mask/record count mismatch");
      count += present;
      total += records[i];
    }
    if (count > slots) throw std::runtime_error("more live ranges than slots");
    ++total_vertices;
    ++small_vertices;
    nonempty_small_vertices += count != 0;
    indexed_records += total;
    effective_ranges += count;
    allocated_slots += slots;
    by_count[count].Add(records);
    by_mask[mask].Add(records);
  }
  static double Fraction(uint64_t numerator, uint64_t denominator) {
    return denominator ? double(numerator) / double(denominator) : 0.0;
  }
  static void Quoted(std::ostream& out, const std::string& value) {
    out << '"';
    for (unsigned char c : value) {
      if (c == '"' || c == '\\') out << '\\' << char(c);
      else if (c < 0x20) {
        const char* hex = "0123456789abcdef";
        out << "\\u00" << hex[c >> 4] << hex[c & 15];
      } else out << char(c);
    }
    out << '"';
  }
  template<class Array> static void ArrayJson(std::ostream& out, const Array& values) {
    out << '[';
    bool first = true;
    for (auto value : values) { if (!first) out << ','; first = false; out << value; }
    out << ']';
  }
  void GroupJson(std::ostream& out, const Group& group) const {
    out << "\"vertices\":" << group.vertices
        << ",\"indexed_records\":" << group.records
        << ",\"body_bytes\":" << group.records * 16
        << ",\"vertex_fraction_all_small\":" << Fraction(group.vertices, small_vertices)
        << ",\"vertex_fraction_nonempty_small\":" << Fraction(group.records ? group.vertices : 0, nonempty_small_vertices)
        << ",\"record_fraction_indexed_small\":" << Fraction(group.records, indexed_records)
        << ",\"level_records\":";
    ArrayJson(out, group.level_records);
  }
  void Json(std::ostream& out, const std::string& tag, uint32_t threshold,
            double seconds) const {
    const auto flags = out.flags(); const auto precision = out.precision();
    out << std::setprecision(12)
        << "{\"schema_version\":1,\"tag\":"; Quoted(out, tag);
    out << ",\"scope\":\"quiescent_small_vertices_L1_plus\""
        << ",\"memtable_and_l0_records_excluded\":true"
        << ",\"small_definition\":\"existing_DB4_large_route_flag\""
        << ",\"records_are_unique_live_edges\":false"
        << ",\"large_vertex_threshold\":" << threshold
        << ",\"total_vertices\":" << total_vertices
        << ",\"small_vertices\":" << small_vertices
        << ",\"large_vertices\":" << large_vertices
        << ",\"nonempty_small_vertices\":" << nonempty_small_vertices
        << ",\"indexed_records\":" << indexed_records
        << ",\"body_bytes\":" << indexed_records * 16
        << ",\"effective_ranges\":" << effective_ranges
        << ",\"allocated_slots\":" << allocated_slots
        << ",\"l0_files\":" << l0_files
        << ",\"sst_files_L1_to_L4\":"; ArrayJson(out, sst_files);
    out << ",\"by_layer_count\":[";
    for (unsigned i = 0; i <= kLevels; ++i) {
      if (i) out << ',';
      out << "{\"layers\":" << i << ','; GroupJson(out, by_count[i]); out << '}';
    }
    out << "],\"by_layer_mask\":[";
    for (unsigned mask = 0; mask < by_mask.size(); ++mask) {
      if (mask) out << ',';
      out << "{\"mask\":" << mask << ",\"levels\":[";
      bool first = true;
      for (unsigned i = 0; i < kLevels; ++i) if (mask & (1u << i)) {
        if (!first) out << ','; first = false; out << i + 1;
      }
      out << "],"; GroupJson(out, by_mask[mask]); out << '}';
    }
    uint64_t vertices = 0, records = 0;
    for (unsigned i = 3; i <= kLevels; ++i) {
      vertices += by_count[i].vertices; records += by_count[i].records;
    }
    out << "],\"at_least_three\":{\"vertices\":" << vertices
        << ",\"indexed_records\":" << records
        << ",\"record_fraction_indexed_small\":" << Fraction(records, indexed_records)
        << "},\"collection_seconds\":" << seconds << '}';
    out.flags(flags); out.precision(precision);
  }
};
}  // namespace lsmgraph
