#pragma once
#include "model.hpp"
#include <array>
#include <cstdint>
#include <memory>
#include <string>
#include <unordered_map>
#include <vector>

namespace arrow {
class RecordBatch;
class Schema;
class Table;
}

namespace certskip {

using FileVersion = std::array<int64_t, 5>;

struct CompiledBound {
    enum class Kind { INT, BOOL, STRING };
    Kind kind = Kind::INT;
    bool has_lower = false;
    bool has_upper = false;
    bool lower_closed = true;
    bool upper_closed = true;
    bool lower_unsigned = false;
    bool upper_unsigned = false;
    int64_t lower_i64 = 0;
    uint64_t lower_u64 = 0;
    int64_t upper_i64 = 0;
    uint64_t upper_u64 = 0;
    bool bool_val = false;
    std::string str_val;
};

struct CompiledTerm {
    std::string name;
    CompiledBound bound;
};

using CompiledRegion = std::vector<CompiledTerm>;

CompiledRegion compile_region(const Region& region);
bool compiled_covers(const CompiledRegion& outer, const CompiledRegion& inner);

struct ColumnGroupStats {
    bool has_null_count = false;
    int64_t null_count = 0;
    bool has_min_max = false;
    bool is_unsigned = false;
    int64_t min_i64 = 0;
    int64_t max_i64 = 0;
    uint64_t min_u64 = 0;
    uint64_t max_u64 = 0;
};

struct FileStatsCache {
    bool initialized = false;
    int num_row_groups = 0;
    std::vector<int64_t> group_num_rows;
    std::vector<int64_t> group_compressed_bytes;
    // Unambiguous top-level column dot-path -> per-row-group integer/null stats.
    std::unordered_map<std::string, std::vector<ColumnGroupStats>> columns;
    size_t memory_bytes() const;
};

struct ExecuteStats {
    int64_t row_groups_read = 0;
    int64_t row_groups_skipped = 0;
    int64_t estimated_bytes_skipped = 0;
    int64_t row_groups_skipped_by_statistics = 0;
    int64_t row_groups_skipped_by_certificates = 0;
    int64_t estimated_bytes_read = 0;
    double planning_seconds = 0.0;
    double read_seconds = 0.0;
    double filter_seconds = 0.0;
};

class NativeCompiledIndex {
public:
    struct Entry {
        Region region;
        CompiledRegion compiled;
        std::vector<std::string> signature;
        std::vector<uint64_t> bitmap;
        size_t memory_bytes() const;
    };

    struct FileBucket {
        std::unordered_map<int, int64_t> group_bytes;
        // Grouped by column signature (sorted column names)
        std::vector<Entry> entries;
        size_t memory_bytes() const;
    };

    void clear();
    void add_certificate(const std::string& path, const FileVersion& version,
                         int row_group, const Region& region, int64_t estimated_bytes);
    void add_group_bitmap(const std::string& path, const FileVersion& version,
                          const Region& region, const std::vector<int>& row_groups,
                          const std::vector<int64_t>& group_bytes);
    void remove_last_entry_for_test();
    void pop_last_entry();

    std::vector<int> matching_groups(const std::string& path, const FileVersion& version,
                                     const Region& query) const;
    void fill_matching_mask(const std::string& path, const FileVersion& version,
                            const CompiledRegion& query, int num_groups,
                            std::vector<uint8_t>& out_mask) const;

    size_t num_certificates() const;
    size_t num_entries() const;
    size_t memory_bytes() const;

    struct CertificateRecord {
        std::string path;
        FileVersion version;
        int row_group;
        Region region;
        int64_t estimated_bytes;
    };
    std::vector<CertificateRecord> certificates() const;

    static size_t estimate_entry_bytes(const Region& region, int max_row_group);
    static size_t base_overhead_bytes();

private:
    struct FileKey {
        std::string path;
        FileVersion version;
        bool operator==(const FileKey& o) const {
            return path == o.path && version == o.version;
        }
    };
    struct FileKeyHash {
        size_t operator()(const FileKey& k) const;
    };
    std::unordered_map<FileKey, FileBucket, FileKeyHash> files_;
};

struct ProcessIOCounters {
    uint64_t physical_read_bytes = 0;
    uint64_t physical_write_bytes = 0;
    uint64_t logical_read_bytes = 0;
    uint64_t logical_write_bytes = 0;
    uint64_t pageins = 0;
    uint64_t phys_footprint_bytes = 0;
    uint64_t peak_rss_bytes = 0;
    bool physical_read_supported = false;
    bool logical_read_supported = false;
};

ProcessIOCounters get_process_io_counters();
bool set_nocache_fd(int fd);

std::shared_ptr<arrow::Table> filter_arrow_table(const std::shared_ptr<arrow::Table>& table,
                                                 const CompiledRegion& query);
std::vector<bool> verify_batch_compiled(const arrow::RecordBatch& batch,
                                        const std::vector<CompiledRegion>& regions,
                                        int64_t max_rows = -1);

}  // namespace certskip
