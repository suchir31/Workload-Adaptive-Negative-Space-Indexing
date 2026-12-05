#pragma once
#include "model.hpp"
#include "fast_engine.hpp"
#include <arrow/api.h>
#include <arrow/io/file.h>
#include <parquet/arrow/reader.h>
namespace certskip {
inline void check(const arrow::Status& status) {
    if (!status.ok()) throw std::runtime_error(status.ToString());
}
template <class T> T take(arrow::Result<T> result) {
    check(result.status());
    return std::move(result).ValueOrDie();
}
class Reader {
    std::shared_ptr<arrow::io::ReadableFile> file_;
    std::unique_ptr<parquet::arrow::FileReader> reader_;
    FileStatsCache stats_cache_;
    std::shared_ptr<arrow::Schema> schema_;
    void ensure_stats_cache();
public:
    explicit Reader(int fd);
    std::shared_ptr<arrow::Table> read(int group);
    std::vector<bool> verify(int group, const std::vector<Region>& regions, int64_t batch_size = 65536);

    int num_row_groups() const;
    FileVersion fd_version() const;
    std::shared_ptr<arrow::Schema> schema();
    const std::vector<int64_t>& group_compressed_bytes();
    const std::vector<int64_t>& group_num_rows();
    std::vector<bool> stats_exclude_mask(const Region& query);
    std::vector<bool> verify_screened(int group, const std::vector<Region>& regions,
                                      int64_t sample_rows = 256, int64_t batch_size = 2048);
    std::shared_ptr<arrow::Table> execute_groups(const std::vector<int>& groups,
                                                 const Region& query, bool use_threads = true);
    std::pair<std::shared_ptr<arrow::Table>, ExecuteStats> execute_indexed(
        const std::string& path, const FileVersion& version,
        const Region& query, const NativeCompiledIndex* index, bool use_threads = true);
    size_t metadata_memory_bytes();

    // Planning only: stats + certificate pruning, no data read. Fills `surviving`.
    ExecuteStats plan_groups(const std::string& path, const FileVersion& version,
                             const Region& query, const NativeCompiledIndex* index,
                             std::vector<int>& surviving);
    // Reads only `groups`. take_materialize: predicate columns first, then Take() just the
    // matching rows of the other columns (no per-group combine/copy). batched=false reads
    // each row group with its own call (ablation baseline for batched reading).
    // sparse_decode: for flat int32/int64/float/double columns, decode only matching rows
    // with Parquet Skip()/ReadBatch() instead of materializing whole column chunks.
    std::pair<std::shared_ptr<arrow::Table>, ExecuteStats> execute_selected(
        const std::vector<int>& groups, const Region& query, bool take_materialize = true,
        bool batched = true, bool use_threads = true, bool sparse_decode = true);
};
std::vector<bool> verify_batch(const arrow::RecordBatch& batch, const std::vector<Region>& regions);
}
