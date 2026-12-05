#include "reader.hpp"
#include <arrow/compute/api_vector.h>
#include <arrow/util/bit_util.h>
#include <parquet/file_reader.h>
#include <parquet/metadata.h>
#include <parquet/schema.h>
#include <parquet/statistics.h>
#include <algorithm>
#include <chrono>
#include <cstring>
#include <fcntl.h>
#include <fstream>
#include <set>
#include <sstream>
#include <sys/stat.h>
#include <unistd.h>

#ifdef __APPLE__
#include <libproc.h>
#include <sys/resource.h>
#endif

namespace certskip {

namespace {

inline int cmp_i64_u64(int64_t a, uint64_t b) {
    if (a < 0) return -1;
    uint64_t au = static_cast<uint64_t>(a);
    return (au > b) - (au < b);
}

inline int cmp_u64_i64(uint64_t a, int64_t b) {
    if (b < 0) return 1;
    uint64_t bu = static_cast<uint64_t>(b);
    return (a > bu) - (a < bu);
}

inline bool match_i64(int64_t v, const CompiledBound& b) {
    if (b.kind != CompiledBound::Kind::INT) return false;
    if (b.has_lower) {
        int c = b.lower_unsigned ? cmp_i64_u64(v, b.lower_u64)
                                 : (v > b.lower_i64) - (v < b.lower_i64);
        if (c < 0 || (c == 0 && !b.lower_closed)) return false;
    }
    if (b.has_upper) {
        int c = b.upper_unsigned ? cmp_i64_u64(v, b.upper_u64)
                                 : (v > b.upper_i64) - (v < b.upper_i64);
        if (c > 0 || (c == 0 && !b.upper_closed)) return false;
    }
    return true;
}

inline bool match_u64(uint64_t v, const CompiledBound& b) {
    if (b.kind != CompiledBound::Kind::INT) return false;
    if (b.has_lower) {
        int c = b.lower_unsigned ? (v > b.lower_u64) - (v < b.lower_u64)
                                 : cmp_u64_i64(v, b.lower_i64);
        if (c < 0 || (c == 0 && !b.lower_closed)) return false;
    }
    if (b.has_upper) {
        int c = b.upper_unsigned ? (v > b.upper_u64) - (v < b.upper_u64)
                                 : cmp_u64_i64(v, b.upper_i64);
        if (c > 0 || (c == 0 && !b.upper_closed)) return false;
    }
    return true;
}

template <typename ArrayType>
void filter_signed_col(const ArrayType& arr, const CompiledBound& b,
                       std::vector<uint8_t>& keep, int64_t n) {
    const auto* vals = arr.raw_values();
    if (arr.null_count() == 0) {
        for (int64_t i = 0; i < n; ++i) {
            if (keep[i] && !match_i64(static_cast<int64_t>(vals[i]), b)) keep[i] = 0;
        }
    } else {
        const uint8_t* null_bm = arr.null_bitmap_data();
        int64_t off = arr.offset();
        for (int64_t i = 0; i < n; ++i) {
            if (keep[i] && (!arrow::bit_util::GetBit(null_bm, off + i) ||
                            !match_i64(static_cast<int64_t>(vals[i]), b))) {
                keep[i] = 0;
            }
        }
    }
}

template <typename ArrayType>
void filter_unsigned_col(const ArrayType& arr, const CompiledBound& b,
                         std::vector<uint8_t>& keep, int64_t n) {
    const auto* vals = arr.raw_values();
    if (arr.null_count() == 0) {
        for (int64_t i = 0; i < n; ++i) {
            if (keep[i] && !match_u64(static_cast<uint64_t>(vals[i]), b)) keep[i] = 0;
        }
    } else {
        const uint8_t* null_bm = arr.null_bitmap_data();
        int64_t off = arr.offset();
        for (int64_t i = 0; i < n; ++i) {
            if (keep[i] && (!arrow::bit_util::GetBit(null_bm, off + i) ||
                            !match_u64(static_cast<uint64_t>(vals[i]), b))) {
                keep[i] = 0;
            }
        }
    }
}

void filter_bool_col(const arrow::BooleanArray& arr, const CompiledBound& b,
                     std::vector<uint8_t>& keep, int64_t n) {
    if (b.kind != CompiledBound::Kind::BOOL) {
        std::fill(keep.begin(), keep.begin() + n, 0);
        return;
    }
    const uint8_t* data = arr.values()->data();
    int64_t off = arr.offset();
    if (arr.null_count() == 0) {
        for (int64_t i = 0; i < n; ++i) {
            if (keep[i] && arrow::bit_util::GetBit(data, off + i) != b.bool_val) keep[i] = 0;
        }
    } else {
        const uint8_t* null_bm = arr.null_bitmap_data();
        for (int64_t i = 0; i < n; ++i) {
            if (keep[i] && (!arrow::bit_util::GetBit(null_bm, off + i) ||
                            arrow::bit_util::GetBit(data, off + i) != b.bool_val)) {
                keep[i] = 0;
            }
        }
    }
}

template <typename StrArr>
void filter_string_col(const StrArr& arr, const CompiledBound& b,
                       std::vector<uint8_t>& keep, int64_t n) {
    if (b.kind != CompiledBound::Kind::STRING) {
        std::fill(keep.begin(), keep.begin() + n, 0);
        return;
    }
    std::string_view target(b.str_val);
    if (arr.null_count() == 0) {
        for (int64_t i = 0; i < n; ++i) {
            if (keep[i] && arr.GetView(i) != target) keep[i] = 0;
        }
    } else {
        const uint8_t* null_bm = arr.null_bitmap_data();
        int64_t off = arr.offset();
        for (int64_t i = 0; i < n; ++i) {
            if (keep[i] && (!arrow::bit_util::GetBit(null_bm, off + i) ||
                            arr.GetView(i) != target)) {
                keep[i] = 0;
            }
        }
    }
}

inline bool eval_cell_compiled(const arrow::Array& arr, int64_t row, const CompiledBound& b) {
    if (arr.null_count() > 0 && !arrow::bit_util::GetBit(arr.null_bitmap_data(), arr.offset() + row)) {
        return false;
    }
    switch (arr.type_id()) {
        case arrow::Type::INT8:
            return match_i64(static_cast<const arrow::Int8Array&>(arr).Value(row), b);
        case arrow::Type::INT16:
            return match_i64(static_cast<const arrow::Int16Array&>(arr).Value(row), b);
        case arrow::Type::INT32:
            return match_i64(static_cast<const arrow::Int32Array&>(arr).Value(row), b);
        case arrow::Type::INT64:
            return match_i64(static_cast<const arrow::Int64Array&>(arr).Value(row), b);
        case arrow::Type::UINT8:
            return match_u64(static_cast<const arrow::UInt8Array&>(arr).Value(row), b);
        case arrow::Type::UINT16:
            return match_u64(static_cast<const arrow::UInt16Array&>(arr).Value(row), b);
        case arrow::Type::UINT32:
            return match_u64(static_cast<const arrow::UInt32Array&>(arr).Value(row), b);
        case arrow::Type::UINT64:
            return match_u64(static_cast<const arrow::UInt64Array&>(arr).Value(row), b);
        case arrow::Type::BOOL:
            return b.kind == CompiledBound::Kind::BOOL &&
                   static_cast<const arrow::BooleanArray&>(arr).Value(row) == b.bool_val;
        case arrow::Type::STRING:
            return b.kind == CompiledBound::Kind::STRING &&
                   static_cast<const arrow::StringArray&>(arr).GetView(row) == b.str_val;
        case arrow::Type::LARGE_STRING:
            return b.kind == CompiledBound::Kind::STRING &&
                   static_cast<const arrow::LargeStringArray&>(arr).GetView(row) == b.str_val;
        default:
            throw std::invalid_argument("Unsupported Arrow predicate type");
    }
}

void apply_term_filter(const arrow::Array& arr, const CompiledBound& b,
                       std::vector<uint8_t>& keep, int64_t n) {
    switch (arr.type_id()) {
        case arrow::Type::INT8:
            filter_signed_col(static_cast<const arrow::Int8Array&>(arr), b, keep, n); break;
        case arrow::Type::INT16:
            filter_signed_col(static_cast<const arrow::Int16Array&>(arr), b, keep, n); break;
        case arrow::Type::INT32:
            filter_signed_col(static_cast<const arrow::Int32Array&>(arr), b, keep, n); break;
        case arrow::Type::INT64:
            filter_signed_col(static_cast<const arrow::Int64Array&>(arr), b, keep, n); break;
        case arrow::Type::UINT8:
            filter_unsigned_col(static_cast<const arrow::UInt8Array&>(arr), b, keep, n); break;
        case arrow::Type::UINT16:
            filter_unsigned_col(static_cast<const arrow::UInt16Array&>(arr), b, keep, n); break;
        case arrow::Type::UINT32:
            filter_unsigned_col(static_cast<const arrow::UInt32Array&>(arr), b, keep, n); break;
        case arrow::Type::UINT64:
            filter_unsigned_col(static_cast<const arrow::UInt64Array&>(arr), b, keep, n); break;
        case arrow::Type::BOOL:
            filter_bool_col(static_cast<const arrow::BooleanArray&>(arr), b, keep, n); break;
        case arrow::Type::STRING:
            filter_string_col(static_cast<const arrow::StringArray&>(arr), b, keep, n); break;
        case arrow::Type::LARGE_STRING:
            filter_string_col(static_cast<const arrow::LargeStringArray&>(arr), b, keep, n); break;
        default:
            throw std::invalid_argument("Unsupported Arrow predicate type");
    }
}

inline bool compiled_bound_eq(const CompiledBound& a, const CompiledBound& b) {
    if (a.kind != b.kind) return false;
    if (a.kind == CompiledBound::Kind::BOOL) return a.bool_val == b.bool_val;
    if (a.kind == CompiledBound::Kind::STRING) return a.str_val == b.str_val;
    if (a.has_lower != b.has_lower || a.has_upper != b.has_upper ||
        a.lower_closed != b.lower_closed || a.upper_closed != b.upper_closed ||
        a.lower_unsigned != b.lower_unsigned || a.upper_unsigned != b.upper_unsigned) return false;
    if (a.has_lower) {
        if (a.lower_unsigned ? (a.lower_u64 != b.lower_u64) : (a.lower_i64 != b.lower_i64)) return false;
    }
    if (a.has_upper) {
        if (a.upper_unsigned ? (a.upper_u64 != b.upper_u64) : (a.upper_i64 != b.upper_i64)) return false;
    }
    return true;
}

inline bool compiled_region_eq(const CompiledRegion& a, const CompiledRegion& b) {
    if (a.size() != b.size()) return false;
    for (size_t i = 0; i < a.size(); ++i) {
        if (a[i].name != b[i].name || !compiled_bound_eq(a[i].bound, b[i].bound)) return false;
    }
    return true;
}

inline size_t string_mem(const std::string& s) {
    return sizeof(std::string) + (s.capacity() > 22 ? s.capacity() + 1 : 0);
}

inline void set_bit(std::vector<uint64_t>& bm, int g) {
    size_t word = static_cast<size_t>(g) >> 6;
    if (word >= bm.size()) bm.resize(word + 1, 0);
    bm[word] |= (uint64_t(1) << (g & 63));
}

}  // namespace

CompiledRegion compile_region(const Region& region) {
    CompiledRegion out;
    out.reserve(region.size());
    for (const auto& [name, iv] : region) {
        CompiledTerm t;
        t.name = name;
        t.bound.has_lower = iv.lower.has_value();
        t.bound.has_upper = iv.upper.has_value();
        t.bound.lower_closed = iv.lower_closed;
        t.bound.upper_closed = iv.upper_closed;
        const Value& ref = iv.lower ? *iv.lower : *iv.upper;
        if (integer(ref)) {
            t.bound.kind = CompiledBound::Kind::INT;
            if (iv.lower) {
                if (iv.lower->index() == 0) {
                    t.bound.lower_unsigned = false;
                    t.bound.lower_i64 = std::get<int64_t>(*iv.lower);
                } else {
                    t.bound.lower_unsigned = true;
                    t.bound.lower_u64 = std::get<uint64_t>(*iv.lower);
                }
            }
            if (iv.upper) {
                if (iv.upper->index() == 0) {
                    t.bound.upper_unsigned = false;
                    t.bound.upper_i64 = std::get<int64_t>(*iv.upper);
                } else {
                    t.bound.upper_unsigned = true;
                    t.bound.upper_u64 = std::get<uint64_t>(*iv.upper);
                }
            }
        } else if (ref.index() == 2) {
            t.bound.kind = CompiledBound::Kind::BOOL;
            t.bound.bool_val = std::get<bool>(ref);
        } else {
            t.bound.kind = CompiledBound::Kind::STRING;
            t.bound.str_val = std::get<std::string>(ref);
        }
        out.push_back(std::move(t));
    }
    return out;
}

bool compiled_covers(const CompiledRegion& outer, const CompiledRegion& inner) {
    // Both CompiledRegions are sorted by column name (from std::map Region).
    size_t j = 0;
    for (const auto& ot : outer) {
        while (j < inner.size() && inner[j].name < ot.name) ++j;
        if (j >= inner.size() || inner[j].name != ot.name) return false;
        const auto& ob = ot.bound;
        const auto& ib = inner[j].bound;
        if (ob.kind != ib.kind) return false;
        if (ob.kind == CompiledBound::Kind::BOOL) {
            if (ob.bool_val != ib.bool_val) return false;
        } else if (ob.kind == CompiledBound::Kind::STRING) {
            if (ob.str_val != ib.str_val) return false;
        } else {
            if (ob.has_lower) {
                if (!ib.has_lower) return false;
                int c;
                if (ib.lower_unsigned == ob.lower_unsigned) {
                    c = ib.lower_unsigned
                        ? (ib.lower_u64 > ob.lower_u64) - (ib.lower_u64 < ob.lower_u64)
                        : (ib.lower_i64 > ob.lower_i64) - (ib.lower_i64 < ob.lower_i64);
                } else if (ib.lower_unsigned) {
                    c = cmp_u64_i64(ib.lower_u64, ob.lower_i64);
                } else {
                    c = cmp_i64_u64(ib.lower_i64, ob.lower_u64);
                }
                if (c < 0 || (c == 0 && ib.lower_closed && !ob.lower_closed)) return false;
            }
            if (ob.has_upper) {
                if (!ib.has_upper) return false;
                int c;
                if (ib.upper_unsigned == ob.upper_unsigned) {
                    c = ib.upper_unsigned
                        ? (ib.upper_u64 > ob.upper_u64) - (ib.upper_u64 < ob.upper_u64)
                        : (ib.upper_i64 > ob.upper_i64) - (ib.upper_i64 < ob.upper_i64);
                } else if (ib.upper_unsigned) {
                    c = cmp_u64_i64(ib.upper_u64, ob.upper_i64);
                } else {
                    c = cmp_i64_u64(ib.upper_i64, ob.upper_u64);
                }
                if (c > 0 || (c == 0 && ib.upper_closed && !ob.upper_closed)) return false;
            }
        }
        ++j;
    }
    return true;
}

size_t FileStatsCache::memory_bytes() const {
    size_t sz = sizeof(FileStatsCache);
    sz += group_num_rows.capacity() * sizeof(int64_t);
    sz += group_compressed_bytes.capacity() * sizeof(int64_t);
    for (const auto& [name, vec] : columns) {
        sz += 32 + string_mem(name) + sizeof(vec) + vec.capacity() * sizeof(ColumnGroupStats);
    }
    return sz;
}

size_t NativeCompiledIndex::Entry::memory_bytes() const {
    size_t sz = sizeof(Entry);
    // std::map node overhead (~48 bytes per node) + string + optional Value strings
    for (const auto& [k, iv] : region) {
        sz += 48 + string_mem(k) + sizeof(Interval);
        if (iv.lower && iv.lower->index() == 3) sz += string_mem(std::get<std::string>(*iv.lower));
        if (iv.upper && iv.upper->index() == 3) sz += string_mem(std::get<std::string>(*iv.upper));
    }
    sz += compiled.capacity() * sizeof(CompiledTerm);
    for (const auto& t : compiled) {
        sz += string_mem(t.name) - sizeof(std::string);
        if (t.bound.str_val.capacity() > 22) sz += t.bound.str_val.capacity() + 1;
    }
    sz += signature.capacity() * sizeof(std::string);
    for (const auto& s : signature) {
        if (s.capacity() > 22) sz += s.capacity() + 1;
    }
    sz += bitmap.capacity() * sizeof(uint64_t);
    return sz;
}

size_t NativeCompiledIndex::FileBucket::memory_bytes() const {
    size_t sz = sizeof(FileBucket);
    sz += group_bytes.size() * 32;  // node + hash slot estimate
    sz += entries.capacity() * sizeof(Entry);
    for (const auto& e : entries) {
        sz += e.memory_bytes() - sizeof(Entry);
    }
    return sz;
}

size_t NativeCompiledIndex::FileKeyHash::operator()(const FileKey& k) const {
    size_t h = std::hash<std::string>{}(k.path);
    for (int64_t v : k.version) {
        h ^= std::hash<int64_t>{}(v) + 0x9e3779b9 + (h << 6) + (h >> 2);
    }
    return h;
}

void NativeCompiledIndex::clear() { files_.clear(); }

void NativeCompiledIndex::add_certificate(const std::string& path, const FileVersion& version,
                                          int row_group, const Region& region,
                                          int64_t estimated_bytes) {
    FileKey fk{path, version};
    auto& bucket = files_[fk];
    bucket.group_bytes[row_group] = estimated_bytes;
    CompiledRegion compiled = compile_region(region);
    for (auto& e : bucket.entries) {
        if (compiled_region_eq(e.compiled, compiled)) {
            set_bit(e.bitmap, row_group);
            return;
        }
    }
    Entry e;
    e.region = region;
    e.compiled = std::move(compiled);
    e.signature.reserve(region.size());
    for (const auto& [k, _] : region) e.signature.push_back(k);
    set_bit(e.bitmap, row_group);
    bucket.entries.push_back(std::move(e));
}

void NativeCompiledIndex::add_group_bitmap(const std::string& path, const FileVersion& version,
                                           const Region& region,
                                           const std::vector<int>& row_groups,
                                           const std::vector<int64_t>& group_bytes) {
    if (row_groups.empty()) return;
    FileKey fk{path, version};
    auto& bucket = files_[fk];
    for (int g : row_groups) {
        if (g >= 0 && static_cast<size_t>(g) < group_bytes.size()) {
            bucket.group_bytes[g] = group_bytes[g];
        }
    }
    CompiledRegion compiled = compile_region(region);
    for (auto& e : bucket.entries) {
        if (compiled_region_eq(e.compiled, compiled)) {
            for (int g : row_groups) set_bit(e.bitmap, g);
            return;
        }
    }
    Entry e;
    e.region = region;
    e.compiled = std::move(compiled);
    e.signature.reserve(region.size());
    for (const auto& [k, _] : region) e.signature.push_back(k);
    for (int g : row_groups) set_bit(e.bitmap, g);
    bucket.entries.push_back(std::move(e));
}

void NativeCompiledIndex::pop_last_entry() {
    for (auto it = files_.begin(); it != files_.end(); ++it) {
        if (!it->second.entries.empty()) {
            it->second.entries.pop_back();
            if (it->second.entries.empty()) files_.erase(it);
            return;
        }
    }
}

std::vector<int> NativeCompiledIndex::matching_groups(const std::string& path,
                                                      const FileVersion& version,
                                                      const Region& query) const {
    auto it = files_.find(FileKey{path, version});
    if (it == files_.end()) return {};
    CompiledRegion cq = compile_region(query);
    std::vector<uint64_t> mask;
    for (const auto& e : it->second.entries) {
        if (compiled_covers(e.compiled, cq)) {
            if (mask.size() < e.bitmap.size()) mask.resize(e.bitmap.size(), 0);
            for (size_t w = 0; w < e.bitmap.size(); ++w) mask[w] |= e.bitmap[w];
        }
    }
    std::vector<int> groups;
    for (size_t w = 0; w < mask.size(); ++w) {
        uint64_t word = mask[w];
        while (word) {
            int bit = __builtin_ctzll(word);
            groups.push_back(static_cast<int>((w << 6) + bit));
            word &= (word - 1);
        }
    }
    return groups;
}

void NativeCompiledIndex::fill_matching_mask(const std::string& path,
                                               const FileVersion& version,
                                               const CompiledRegion& query,
                                               int num_groups,
                                               std::vector<uint8_t>& out_mask) const {
    out_mask.assign(num_groups, 0);
    auto it = files_.find(FileKey{path, version});
    if (it == files_.end()) return;
    size_t words = (static_cast<size_t>(num_groups) + 63) >> 6;
    std::vector<uint64_t> mask(words, 0);
    for (const auto& e : it->second.entries) {
        if (compiled_covers(e.compiled, query)) {
            size_t lim = std::min(words, e.bitmap.size());
            for (size_t w = 0; w < lim; ++w) mask[w] |= e.bitmap[w];
        }
    }
    for (size_t w = 0; w < words; ++w) {
        uint64_t word = mask[w];
        while (word) {
            int bit = __builtin_ctzll(word);
            int g = static_cast<int>((w << 6) + bit);
            if (g < num_groups) out_mask[g] = 1;
            word &= (word - 1);
        }
    }
}

size_t NativeCompiledIndex::num_certificates() const {
    size_t total = 0;
    for (const auto& [_, b] : files_) {
        for (const auto& e : b.entries) {
            for (uint64_t w : e.bitmap) total += static_cast<size_t>(__builtin_popcountll(w));
        }
    }
    return total;
}

size_t NativeCompiledIndex::num_entries() const {
    size_t total = 0;
    for (const auto& [_, b] : files_) total += b.entries.size();
    return total;
}

size_t NativeCompiledIndex::memory_bytes() const {
    size_t sz = sizeof(NativeCompiledIndex);
    sz += files_.bucket_count() * sizeof(void*);
    for (const auto& [fk, b] : files_) {
        sz += 32 + string_mem(fk.path) + sizeof(FileVersion) + b.memory_bytes();
    }
    return sz;
}

std::vector<NativeCompiledIndex::CertificateRecord> NativeCompiledIndex::certificates() const {
    std::vector<CertificateRecord> out;
    for (const auto& [fk, b] : files_) {
        for (const auto& e : b.entries) {
            for (size_t w = 0; w < e.bitmap.size(); ++w) {
                uint64_t word = e.bitmap[w];
                while (word) {
                    int bit = __builtin_ctzll(word);
                    int g = static_cast<int>((w << 6) + bit);
                    auto git = b.group_bytes.find(g);
                    int64_t est = git != b.group_bytes.end() ? git->second : 0;
                    out.push_back(CertificateRecord{fk.path, fk.version, g, e.region, est});
                    word &= (word - 1);
                }
            }
        }
    }
    return out;
}

size_t NativeCompiledIndex::estimate_entry_bytes(const Region& region, int max_row_group) {
    Entry e;
    e.region = region;
    e.compiled = compile_region(region);
    e.signature.reserve(region.size());
    for (const auto& [k, _] : region) e.signature.push_back(k);
    if (max_row_group >= 0) set_bit(e.bitmap, max_row_group);
    // Add 40 bytes slack for vector growth/group_bytes entries.
    return e.memory_bytes() + 40;
}

size_t NativeCompiledIndex::base_overhead_bytes() {
    return sizeof(NativeCompiledIndex) + 256;
}

std::shared_ptr<arrow::Table> filter_arrow_table(const std::shared_ptr<arrow::Table>& table,
                                                 const CompiledRegion& query) {
    if (query.empty() || table->num_rows() == 0) {
        return table;
    }
    arrow::TableBatchReader reader(*table);
    std::vector<std::shared_ptr<arrow::RecordBatch>> out_batches;
    std::vector<uint8_t> keep;
    while (true) {
        std::shared_ptr<arrow::RecordBatch> batch;
        check(reader.ReadNext(&batch));
        if (!batch) break;
        int64_t n = batch->num_rows();
        if (n == 0) continue;
        keep.assign(static_cast<size_t>(n), 1);
        for (const auto& term : query) {
            auto col = batch->GetColumnByName(term.name);
            if (!col) throw std::invalid_argument("Unknown or ambiguous column: " + term.name);
            apply_term_filter(*col, term.bound, keep, n);
        }
        int64_t kept = 0;
        for (int64_t i = 0; i < n; ++i) kept += keep[i];
        if (kept == 0) continue;
        if (kept == n) {
            out_batches.push_back(std::move(batch));
            continue;
        }
        std::shared_ptr<arrow::Buffer> bit_buf = take(arrow::AllocateBuffer(arrow::bit_util::BytesForBits(n)));
        std::memset(bit_buf->mutable_data(), 0, static_cast<size_t>(bit_buf->size()));
        uint8_t* raw = bit_buf->mutable_data();
        for (int64_t i = 0; i < n; ++i) {
            if (keep[i]) arrow::bit_util::SetBit(raw, i);
        }
        auto filter_arr = std::make_shared<arrow::BooleanArray>(n, bit_buf);
        auto res = take(arrow::compute::Filter(batch, filter_arr));
        out_batches.push_back(res.record_batch());
    }
    if (out_batches.empty()) {
        return take(arrow::Table::MakeEmpty(table->schema()));
    }
    return take(arrow::Table::FromRecordBatches(table->schema(), out_batches));
}

std::vector<bool> verify_batch_compiled(const arrow::RecordBatch& batch,
                                        const std::vector<CompiledRegion>& regions,
                                        int64_t max_rows) {
    int64_t limit = max_rows >= 0 ? std::min(max_rows, batch.num_rows()) : batch.num_rows();
    std::vector<bool> empty(regions.size(), true);
    for (size_t c = 0; c < regions.size(); ++c) {
        std::vector<std::pair<const arrow::Array*, const CompiledBound*>> terms;
        terms.reserve(regions[c].size());
        for (const auto& t : regions[c]) {
            auto col = batch.GetColumnByName(t.name);
            if (!col) throw std::invalid_argument("Unknown or ambiguous column: " + t.name);
            terms.emplace_back(col.get(), &t.bound);
        }
        for (int64_t row = 0; row < limit; ++row) {
            bool match = true;
            for (const auto& [col, bound] : terms) {
                if (!eval_cell_compiled(*col, row, *bound)) {
                    match = false;
                    break;
                }
            }
            if (match) {
                empty[c] = false;
                break;
            }
        }
    }
    return empty;
}

void Reader::ensure_stats_cache() {
    if (stats_cache_.initialized) return;
    check(reader_->GetSchema(&schema_));
    const auto* pq_meta = reader_->parquet_reader()->metadata().get();
    const auto* pq_schema = pq_meta->schema();
    int num_groups = pq_meta->num_row_groups();
    stats_cache_.num_row_groups = num_groups;
    stats_cache_.group_num_rows.resize(num_groups);
    stats_cache_.group_compressed_bytes.resize(num_groups);

    // Count dot-path occurrences so nested collisions are skipped identically to _stats_exclude.
    std::unordered_map<std::string, int> path_counts;
    int num_cols = pq_schema->num_columns();
    std::vector<std::string> col_paths(num_cols);
    for (int i = 0; i < num_cols; ++i) {
        col_paths[i] = pq_schema->Column(i)->path()->ToDotString();
        path_counts[col_paths[i]] += 1;
    }

    std::vector<int> tracked_cols;
    for (int i = 0; i < num_cols; ++i) {
        if (path_counts[col_paths[i]] == 1) {
            tracked_cols.push_back(i);
            stats_cache_.columns[col_paths[i]].resize(num_groups);
        }
    }

    for (int g = 0; g < num_groups; ++g) {
        auto rg = pq_meta->RowGroup(g);
        stats_cache_.group_num_rows[g] = rg->num_rows();
        int64_t bytes = 0;
        for (int c = 0; c < rg->num_columns(); ++c) {
            bytes += rg->ColumnChunk(c)->total_compressed_size();
        }
        stats_cache_.group_compressed_bytes[g] = bytes;

        for (int c : tracked_cols) {
            auto chunk = rg->ColumnChunk(c);
            auto stats = chunk->statistics();
            if (!stats) continue;
            auto& cs = stats_cache_.columns[col_paths[c]][g];
            if (stats->HasNullCount()) {
                cs.has_null_count = true;
                cs.null_count = stats->null_count();
            }
            const auto* descr = pq_schema->Column(c);
            const auto& lt = descr->logical_type();
            bool is_plain_int = lt->is_none() || lt->is_int();
            if (stats->HasMinMax() && is_plain_int) {
                bool is_unsigned = descr->sort_order() == parquet::SortOrder::UNSIGNED;
                if (stats->physical_type() == parquet::Type::INT32) {
                    const auto* s32 = static_cast<const parquet::Int32Statistics*>(stats.get());
                    cs.has_min_max = true;
                    cs.is_unsigned = is_unsigned;
                    if (is_unsigned) {
                        cs.min_u64 = static_cast<uint32_t>(s32->min());
                        cs.max_u64 = static_cast<uint32_t>(s32->max());
                    } else {
                        cs.min_i64 = static_cast<int64_t>(s32->min());
                        cs.max_i64 = static_cast<int64_t>(s32->max());
                    }
                } else if (stats->physical_type() == parquet::Type::INT64) {
                    const auto* s64 = static_cast<const parquet::Int64Statistics*>(stats.get());
                    cs.has_min_max = true;
                    cs.is_unsigned = is_unsigned;
                    if (is_unsigned) {
                        cs.min_u64 = static_cast<uint64_t>(s64->min());
                        cs.max_u64 = static_cast<uint64_t>(s64->max());
                    } else {
                        cs.min_i64 = s64->min();
                        cs.max_i64 = s64->max();
                    }
                }
            }
        }
    }
    stats_cache_.initialized = true;
}

int Reader::num_row_groups() const {
    return reader_->num_row_groups();
}

FileVersion Reader::fd_version() const {
    struct stat st{};
    if (fstat(file_->file_descriptor(), &st) != 0) {
        throw std::runtime_error("fstat failed on open reader");
    }
#ifdef __APPLE__
    int64_t mtime = static_cast<int64_t>(st.st_mtimespec.tv_sec) * 1000000000LL + st.st_mtimespec.tv_nsec;
    int64_t ctime = static_cast<int64_t>(st.st_ctimespec.tv_sec) * 1000000000LL + st.st_ctimespec.tv_nsec;
#else
    int64_t mtime = static_cast<int64_t>(st.st_mtim.tv_sec) * 1000000000LL + st.st_mtim.tv_nsec;
    int64_t ctime = static_cast<int64_t>(st.st_ctim.tv_sec) * 1000000000LL + st.st_ctim.tv_nsec;
#endif
    return FileVersion{static_cast<int64_t>(st.st_dev), static_cast<int64_t>(st.st_ino),
                       static_cast<int64_t>(st.st_size), mtime, ctime};
}

std::shared_ptr<arrow::Schema> Reader::schema() {
    ensure_stats_cache();
    return schema_;
}

const std::vector<int64_t>& Reader::group_compressed_bytes() {
    ensure_stats_cache();
    return stats_cache_.group_compressed_bytes;
}

const std::vector<int64_t>& Reader::group_num_rows() {
    ensure_stats_cache();
    return stats_cache_.group_num_rows;
}

static bool stats_exclude_group(const ColumnGroupStats& cs, int64_t num_rows, const CompiledBound& b) {
    if (cs.has_null_count && cs.null_count == num_rows) return true;
    if (!cs.has_min_max || b.kind != CompiledBound::Kind::INT) return false;
    if (b.has_lower) {
        int c;
        if (cs.is_unsigned == b.lower_unsigned) {
            c = cs.is_unsigned
                ? (cs.max_u64 > b.lower_u64) - (cs.max_u64 < b.lower_u64)
                : (cs.max_i64 > b.lower_i64) - (cs.max_i64 < b.lower_i64);
        } else if (cs.is_unsigned) {
            c = cmp_u64_i64(cs.max_u64, b.lower_i64);
        } else {
            c = cmp_i64_u64(cs.max_i64, b.lower_u64);
        }
        if (c < 0 || (c == 0 && !b.lower_closed)) return true;
    }
    if (b.has_upper) {
        int c;
        if (cs.is_unsigned == b.upper_unsigned) {
            c = cs.is_unsigned
                ? (cs.min_u64 > b.upper_u64) - (cs.min_u64 < b.upper_u64)
                : (cs.min_i64 > b.upper_i64) - (cs.min_i64 < b.upper_i64);
        } else if (cs.is_unsigned) {
            c = cmp_u64_i64(cs.min_u64, b.upper_i64);
        } else {
            c = cmp_i64_u64(cs.min_i64, b.upper_u64);
        }
        if (c > 0 || (c == 0 && !b.upper_closed)) return true;
    }
    return false;
}

std::vector<bool> Reader::stats_exclude_mask(const Region& query) {
    ensure_stats_cache();
    int n = stats_cache_.num_row_groups;
    std::vector<bool> excluded(n, false);
    if (query.empty() || n == 0) return excluded;
    CompiledRegion cq = compile_region(query);
    for (const auto& term : cq) {
        auto it = stats_cache_.columns.find(term.name);
        if (it == stats_cache_.columns.end()) continue;
        const auto& vec = it->second;
        for (int g = 0; g < n; ++g) {
            if (!excluded[g] && stats_exclude_group(vec[g], stats_cache_.group_num_rows[g], term.bound)) {
                excluded[g] = true;
            }
        }
    }
    return excluded;
}

std::vector<bool> Reader::verify_screened(int group, const std::vector<Region>& regions,
                                          int64_t sample_rows, int64_t batch_size) {
    if (sample_rows <= 0 || batch_size <= 0) throw std::invalid_argument("Sample and batch sizes must be positive");
    if (group < 0 || group >= reader_->num_row_groups()) throw std::invalid_argument("Invalid row group");
    if (regions.empty()) return {};
    ensure_stats_cache();
    const auto* parquet_schema = reader_->parquet_reader()->metadata()->schema();
    std::set<int> indices;
    for (const auto& region : regions) {
        for (const auto& [name, _] : region) {
            int field = schema_->GetFieldIndex(name);
            if (field < 0) throw std::invalid_argument("Unknown or ambiguous column: " + name);
            for (int i = 0; i < parquet_schema->num_columns(); ++i) {
                if (parquet_schema->GetColumnRoot(i)->name() == name) indices.insert(i);
            }
        }
    }
    if (indices.empty()) {
        bool empty = stats_cache_.group_num_rows[group] == 0;
        return std::vector<bool>(regions.size(), empty);
    }

    std::vector<CompiledRegion> compiled;
    compiled.reserve(regions.size());
    for (const auto& r : regions) compiled.push_back(compile_region(r));

    reader_->set_batch_size(batch_size);
    auto batches = take(reader_->GetRecordBatchReader(
        {group}, std::vector<int>(indices.begin(), indices.end())));
    std::vector<bool> empty(regions.size(), true);
    bool first_batch = true;
    while (true) {
        auto batch = take(batches->Next());
        if (!batch) break;

        // Stage 1 on the first batch: screen only the first sample_rows with compiled loops.
        int64_t first_limit = first_batch ? std::min(sample_rows, batch->num_rows()) : batch->num_rows();
        std::vector<CompiledRegion> pending;
        std::vector<size_t> ids;
        for (size_t i = 0; i < regions.size(); ++i) {
            if (empty[i]) {
                pending.push_back(compiled[i]);
                ids.push_back(i);
            }
        }
        auto absent = verify_batch_compiled(*batch, pending, first_limit);
        for (size_t i = 0; i < ids.size(); ++i) empty[ids[i]] = absent[i];
        if (std::none_of(empty.begin(), empty.end(), [](bool v) { return v; })) break;

        // Stage 2 if first batch had more than sample_rows: finish exact verification on remainder.
        if (first_batch && batch->num_rows() > first_limit) {
            auto tail = batch->Slice(first_limit);
            pending.clear();
            ids.clear();
            for (size_t i = 0; i < regions.size(); ++i) {
                if (empty[i]) {
                    pending.push_back(compiled[i]);
                    ids.push_back(i);
                }
            }
            absent = verify_batch_compiled(*tail, pending, -1);
            for (size_t i = 0; i < ids.size(); ++i) empty[ids[i]] = absent[i];
            if (std::none_of(empty.begin(), empty.end(), [](bool v) { return v; })) break;
        }
        first_batch = false;
    }
    return empty;
}

std::shared_ptr<arrow::Table> Reader::execute_groups(const std::vector<int>& groups,
                                                     const Region& query, bool use_threads) {
    ensure_stats_cache();
    if (groups.empty()) {
        return take(arrow::Table::MakeEmpty(schema_));
    }
    reader_->set_use_threads(use_threads);
    std::shared_ptr<arrow::Table> table;
    check(reader_->ReadRowGroups(groups, &table));
    if (query.empty() || table->num_rows() == 0) return table;
    CompiledRegion cq = compile_region(query);
    return filter_arrow_table(table, cq);
}

std::pair<std::shared_ptr<arrow::Table>, ExecuteStats> Reader::execute_indexed(
    const std::string& path, const FileVersion& version,
    const Region& query, const NativeCompiledIndex* index, bool use_threads) {
    using clk = std::chrono::steady_clock;
    auto t0 = clk::now();
    ensure_stats_cache();
    int n = stats_cache_.num_row_groups;
    CompiledRegion cq = compile_region(query);

    std::vector<uint8_t> cert_mask;
    if (index != nullptr) {
        index->fill_matching_mask(path, version, cq, n, cert_mask);
    } else {
        cert_mask.assign(n, 0);
    }

    std::vector<bool> ordinary = stats_exclude_mask(query);
    std::vector<int> surviving;
    surviving.reserve(n);
    ExecuteStats stats;
    for (int g = 0; g < n; ++g) {
        int64_t gbytes = stats_cache_.group_compressed_bytes[g];
        bool ord = ordinary[g];
        bool cert = !ord && cert_mask[g];
        if (ord || cert) {
            stats.row_groups_skipped += 1;
            stats.row_groups_skipped_by_statistics += ord ? 1 : 0;
            stats.row_groups_skipped_by_certificates += cert ? 1 : 0;
            stats.estimated_bytes_skipped += gbytes;
        } else {
            surviving.push_back(g);
            stats.row_groups_read += 1;
            stats.estimated_bytes_read += gbytes;
        }
    }
    auto t1 = clk::now();
    stats.planning_seconds = std::chrono::duration<double>(t1 - t0).count();

    if (surviving.empty()) {
        return {take(arrow::Table::MakeEmpty(schema_)), stats};
    }

    auto t2 = clk::now();
    reader_->set_use_threads(use_threads);
    const auto* pq_schema = reader_->parquet_reader()->metadata()->schema();
    bool flat_schema = !cq.empty() &&
                       pq_schema->num_columns() == schema_->num_fields() &&
                       static_cast<int>(cq.size()) < schema_->num_fields();
    if (flat_schema) {
        for (int i = 0; i < schema_->num_fields(); ++i) {
            if (pq_schema->Column(i)->path()->ToDotString() != schema_->field(i)->name()) {
                flat_schema = false;
                break;
            }
        }
    }

    if (!flat_schema) {
        std::shared_ptr<arrow::Table> table;
        check(reader_->ReadRowGroups(surviving, &table));
        auto t3 = clk::now();
        stats.read_seconds = std::chrono::duration<double>(t3 - t2).count();

        auto t4 = clk::now();
        if (!cq.empty() && table->num_rows() > 0) {
            table = filter_arrow_table(table, cq);
        }
        auto t5 = clk::now();
        stats.filter_seconds = std::chrono::duration<double>(t5 - t4).count();
        return {table, stats};
    }

    // Two-phase late materialization for flat schemas: read predicate columns first,
    // then read remaining columns only for surviving row groups that have >= 1 matching row.
    std::vector<int> pred_cols;
    std::vector<int> other_cols;
    std::vector<bool> is_pred(schema_->num_fields(), false);
    for (const auto& t : cq) {
        int idx = schema_->GetFieldIndex(t.name);
        if (idx < 0) throw std::invalid_argument("Unknown or ambiguous column: " + t.name);
        is_pred[idx] = true;
    }
    for (int i = 0; i < schema_->num_fields(); ++i) {
        if (is_pred[i]) pred_cols.push_back(i);
        else other_cols.push_back(i);
    }

    std::shared_ptr<arrow::Table> pred_table;
    check(reader_->ReadRowGroups(surviving, pred_cols, &pred_table));
    auto t3 = clk::now();

    std::vector<int> nonempty_groups;
    std::vector<std::shared_ptr<arrow::RecordBatch>> filtered_pred_batches;
    std::vector<std::shared_ptr<arrow::BooleanArray>> group_masks;
    int64_t row_off = 0;
    std::vector<uint8_t> keep;
    for (int g : surviving) {
        int64_t gn = stats_cache_.group_num_rows[g];
        if (gn == 0) continue;
        auto slice_tbl = pred_table->Slice(row_off, gn);
        row_off += gn;

        // Evaluate predicate on this group's slice (combine batches if multiple chunks).
        auto slice_combined = take(slice_tbl->CombineChunks());
        // Build a single RecordBatch of pred_cols for fast evaluation.
        std::vector<std::shared_ptr<arrow::Array>> col_arrs;
        col_arrs.reserve(pred_cols.size());
        for (int ci = 0; ci < slice_combined->num_columns(); ++ci) {
            col_arrs.push_back(slice_combined->column(ci)->chunk(0));
        }
        auto batch = arrow::RecordBatch::Make(slice_combined->schema(), gn, col_arrs);
        keep.assign(static_cast<size_t>(gn), 1);
        for (const auto& term : cq) {
            auto col = batch->GetColumnByName(term.name);
            apply_term_filter(*col, term.bound, keep, gn);
        }
        int64_t kept = 0;
        for (int64_t i = 0; i < gn; ++i) kept += keep[i];
        if (kept == 0) continue;

        nonempty_groups.push_back(g);
        if (kept == gn) {
            filtered_pred_batches.push_back(batch);
            group_masks.push_back(nullptr);
        } else {
            std::shared_ptr<arrow::Buffer> bit_buf = take(arrow::AllocateBuffer(arrow::bit_util::BytesForBits(gn)));
            std::memset(bit_buf->mutable_data(), 0, static_cast<size_t>(bit_buf->size()));
            uint8_t* raw = bit_buf->mutable_data();
            for (int64_t i = 0; i < gn; ++i) {
                if (keep[i]) arrow::bit_util::SetBit(raw, i);
            }
            auto mask = std::make_shared<arrow::BooleanArray>(gn, bit_buf);
            auto res = take(arrow::compute::Filter(batch, mask));
            filtered_pred_batches.push_back(res.record_batch());
            group_masks.push_back(mask);
        }
    }
    auto t4 = clk::now();

    if (nonempty_groups.empty()) {
        stats.read_seconds = std::chrono::duration<double>(t3 - t2).count();
        stats.filter_seconds = std::chrono::duration<double>(t4 - t3).count();
        return {take(arrow::Table::MakeEmpty(schema_)), stats};
    }

    auto t5 = clk::now();
    std::shared_ptr<arrow::Table> other_table;
    check(reader_->ReadRowGroups(nonempty_groups, other_cols, &other_table));
    auto t6 = clk::now();

    std::vector<std::shared_ptr<arrow::RecordBatch>> filtered_other_batches;
    int64_t other_off = 0;
    for (size_t idx = 0; idx < nonempty_groups.size(); ++idx) {
        int64_t gn = stats_cache_.group_num_rows[nonempty_groups[idx]];
        auto slice_tbl = other_table->Slice(other_off, gn);
        other_off += gn;
        auto slice_combined = take(slice_tbl->CombineChunks());
        std::vector<std::shared_ptr<arrow::Array>> col_arrs;
        col_arrs.reserve(other_cols.size());
        for (int ci = 0; ci < slice_combined->num_columns(); ++ci) {
            col_arrs.push_back(slice_combined->column(ci)->chunk(0));
        }
        auto batch = arrow::RecordBatch::Make(slice_combined->schema(), gn, col_arrs);
        if (group_masks[idx] == nullptr) {
            filtered_other_batches.push_back(batch);
        } else {
            auto res = take(arrow::compute::Filter(batch, group_masks[idx]));
            filtered_other_batches.push_back(res.record_batch());
        }
    }
    auto pred_final = take(arrow::Table::FromRecordBatches(pred_table->schema(), filtered_pred_batches));
    auto other_final = take(arrow::Table::FromRecordBatches(other_table->schema(), filtered_other_batches));

    std::vector<std::shared_ptr<arrow::ChunkedArray>> final_cols(schema_->num_fields());
    for (size_t i = 0; i < pred_cols.size(); ++i) final_cols[pred_cols[i]] = pred_final->column(static_cast<int>(i));
    for (size_t i = 0; i < other_cols.size(); ++i) final_cols[other_cols[i]] = other_final->column(static_cast<int>(i));
    auto final_table = arrow::Table::Make(schema_, final_cols);
    auto t7 = clk::now();

    stats.read_seconds = std::chrono::duration<double>(t3 - t2).count() +
                         std::chrono::duration<double>(t6 - t5).count();
    stats.filter_seconds = std::chrono::duration<double>(t4 - t3).count() +
                           std::chrono::duration<double>(t7 - t6).count();
    return {final_table, stats};
}

size_t Reader::metadata_memory_bytes() {
    ensure_stats_cache();
    // Include conservative base Reader/Parquet metadata overhead estimate.
    return sizeof(Reader) + stats_cache_.memory_bytes() + 4096;
}

ProcessIOCounters get_process_io_counters() {
    ProcessIOCounters out;
#ifdef __APPLE__
    rusage_info_v4 info{};
    if (proc_pid_rusage(getpid(), RUSAGE_INFO_V4, reinterpret_cast<rusage_info_t*>(&info)) == 0) {
        out.physical_read_bytes = info.ri_diskio_bytesread;
        out.physical_write_bytes = info.ri_diskio_byteswritten;
        out.logical_write_bytes = info.ri_logical_writes;
        out.pageins = info.ri_pageins;
        out.phys_footprint_bytes = info.ri_phys_footprint;
        out.peak_rss_bytes = info.ri_lifetime_max_phys_footprint;
        out.physical_read_supported = true;
    }
#elif defined(__linux__)
    std::ifstream io_file("/proc/self/io");
    std::string key;
    uint64_t val = 0;
    while (io_file >> key >> val) {
        if (key == "read_bytes:") { out.physical_read_bytes = val; out.physical_read_supported = true; }
        else if (key == "write_bytes:") out.physical_write_bytes = val;
        else if (key == "rchar:") { out.logical_read_bytes = val; out.logical_read_supported = true; }
        else if (key == "wchar:") out.logical_write_bytes = val;
    }
    std::ifstream st_file("/proc/self/status");
    std::string line;
    while (std::getline(st_file, line)) {
        if (line.rfind("VmRSS:", 0) == 0) {
            std::istringstream iss(line.substr(6));
            uint64_t kb = 0; iss >> kb;
            out.phys_footprint_bytes = kb * 1024;
        } else if (line.rfind("VmHWM:", 0) == 0) {
            std::istringstream iss(line.substr(6));
            uint64_t kb = 0; iss >> kb;
            out.peak_rss_bytes = kb * 1024;
        }
    }
#endif
    return out;
}

bool set_nocache_fd(int fd) {
#ifdef __APPLE__
    return fcntl(fd, F_NOCACHE, 1) == 0;
#elif defined(__linux__)
    return posix_fadvise(fd, 0, 0, POSIX_FADV_DONTNEED) == 0;
#else
    (void)fd;
    return false;
#endif
}

}  // namespace certskip
