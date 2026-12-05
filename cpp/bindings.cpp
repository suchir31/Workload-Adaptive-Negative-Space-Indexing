#include "reader.hpp"
#include <arrow/python/pyarrow.h>
#include <pybind11/pybind11.h>
#include <pybind11/stl.h>
namespace py = pybind11;
using namespace certskip;
static std::optional<Value> value(py::handle item) {
    if (item.is_none()) return std::nullopt;
    if (PyBool_Check(item.ptr())) return Value(py::cast<bool>(item));
    if (PyLong_Check(item.ptr())) {
        int overflow = 0;
        auto v = PyLong_AsLongLongAndOverflow(item.ptr(), &overflow);
        if (PyErr_Occurred()) throw py::error_already_set();
        if (!overflow) return Value(int64_t(v));
        auto u = PyLong_AsUnsignedLongLong(item.ptr());
        if (PyErr_Occurred()) throw py::error_already_set();
        return Value(uint64_t(u));
    }
    if (PyUnicode_Check(item.ptr())) return Value(py::cast<std::string>(item));
    throw py::type_error("Unsupported scalar");
}
static Region region(py::dict input) {
    Region result;
    for (auto term : input) {
        auto bound = py::cast<py::dict>(term.second);
        Interval i{value(bound["lower"]), value(bound["upper"]),
                   py::cast<bool>(bound["lower_closed"]), py::cast<bool>(bound["upper_closed"])};
        if (!i.lower && !i.upper) throw py::value_error("Unbounded interval");
        if (i.lower && i.upper && (!same_type(*i.lower, *i.upper) ||
            compare(*i.lower, *i.upper) > 0 || (compare(*i.lower, *i.upper) == 0 &&
            (!i.lower_closed || !i.upper_closed)))) throw py::value_error("Invalid interval");
        const auto& endpoint = i.lower ? *i.lower : *i.upper;
        if (!integer(endpoint) && (!i.lower || !i.upper || compare(*i.lower, *i.upper) != 0 ||
            !i.lower_closed || !i.upper_closed)) throw py::value_error("Equality required");
        result.emplace(py::cast<std::string>(term.first), i);
    }
    return result;
}
static py::object value_to_py(const Value& v) {
    if (v.index() == 0) return py::int_(std::get<int64_t>(v));
    if (v.index() == 1) return py::int_(std::get<uint64_t>(v));
    if (v.index() == 2) return py::bool_(std::get<bool>(v));
    return py::str(std::get<std::string>(v));
}
static py::dict region_to_py(const Region& r) {
    py::dict d;
    for (const auto& [name, iv] : r) {
        py::dict b;
        b["lower"] = iv.lower ? value_to_py(*iv.lower) : py::none();
        b["upper"] = iv.upper ? value_to_py(*iv.upper) : py::none();
        b["lower_closed"] = py::bool_(iv.lower_closed);
        b["upper_closed"] = py::bool_(iv.upper_closed);
        d[py::str(name)] = b;
    }
    return d;
}
static FileVersion version_from_tuple(py::tuple t) {
    if (t.size() != 5) throw py::value_error("Version tuple must have 5 elements");
    FileVersion v;
    for (size_t i = 0; i < 5; ++i) v[i] = py::cast<int64_t>(t[i]);
    return v;
}
PYBIND11_MODULE(_native, m) {
    if (arrow::py::import_pyarrow() < 0) throw py::error_already_set();
    m.def("covers", [](py::dict outer, py::dict inner) { return covers(region(outer), region(inner)); });
    m.def("select", &certskip::select, py::arg("costs"), py::arg("benefits"),
          py::arg("budget"), py::arg("account_overlap") = true);
    m.def("set_nocache", &certskip::set_nocache_fd, py::arg("fd"));
    m.def("io_counters", []() {
        auto c = get_process_io_counters();
        py::dict d;
        d["physical_read_bytes"] = c.physical_read_bytes;
        d["physical_write_bytes"] = c.physical_write_bytes;
        d["logical_read_bytes"] = c.logical_read_bytes;
        d["logical_write_bytes"] = c.logical_write_bytes;
        d["pageins"] = c.pageins;
        d["phys_footprint_bytes"] = c.phys_footprint_bytes;
        d["peak_rss_bytes"] = c.peak_rss_bytes;
        d["physical_read_supported"] = c.physical_read_supported;
        d["logical_read_supported"] = c.logical_read_supported;
        return d;
    });

    py::class_<ExecuteStats>(m, "ExecuteStats")
        .def_readonly("row_groups_read", &ExecuteStats::row_groups_read)
        .def_readonly("row_groups_skipped", &ExecuteStats::row_groups_skipped)
        .def_readonly("estimated_bytes_skipped", &ExecuteStats::estimated_bytes_skipped)
        .def_readonly("row_groups_skipped_by_statistics", &ExecuteStats::row_groups_skipped_by_statistics)
        .def_readonly("row_groups_skipped_by_certificates", &ExecuteStats::row_groups_skipped_by_certificates)
        .def_readonly("estimated_bytes_read", &ExecuteStats::estimated_bytes_read)
        .def_readonly("planning_seconds", &ExecuteStats::planning_seconds)
        .def_readonly("read_seconds", &ExecuteStats::read_seconds)
        .def_readonly("filter_seconds", &ExecuteStats::filter_seconds);

    py::class_<NativeCompiledIndex>(m, "NativeCompiledIndex")
        .def(py::init<>())
        .def("clear", &NativeCompiledIndex::clear)
        .def("add_certificate", [](NativeCompiledIndex& idx, const std::string& path, py::tuple ver,
                                   int row_group, py::dict reg, int64_t est_bytes) {
            idx.add_certificate(path, version_from_tuple(ver), row_group, region(reg), est_bytes);
        })
        .def("add_group_bitmap", [](NativeCompiledIndex& idx, const std::string& path, py::tuple ver,
                                    py::dict reg, const std::vector<int>& groups,
                                    const std::vector<int64_t>& gbytes) {
            idx.add_group_bitmap(path, version_from_tuple(ver), region(reg), groups, gbytes);
        })
        .def("pop_last_entry", &NativeCompiledIndex::pop_last_entry)
        .def("matching_groups", [](const NativeCompiledIndex& idx, const std::string& path,
                                   py::tuple ver, py::dict reg) {
            return idx.matching_groups(path, version_from_tuple(ver), region(reg));
        })
        .def("num_certificates", &NativeCompiledIndex::num_certificates)
        .def("num_entries", &NativeCompiledIndex::num_entries)
        .def_property_readonly("memory_bytes", &NativeCompiledIndex::memory_bytes)
        .def("certificates", [](const NativeCompiledIndex& idx) {
            py::list out;
            for (const auto& r : idx.certificates()) {
                py::tuple vt = py::make_tuple(r.version[0], r.version[1], r.version[2], r.version[3], r.version[4]);
                out.append(py::make_tuple(r.path, vt, r.row_group, region_to_py(r.region), r.estimated_bytes));
            }
            return out;
        })
        .def_static("estimate_entry_bytes", [](py::dict reg, int max_rg) {
            return NativeCompiledIndex::estimate_entry_bytes(region(reg), max_rg);
        })
        .def_static("base_overhead_bytes", &NativeCompiledIndex::base_overhead_bytes);

    py::class_<Reader>(m, "Reader")
        .def(py::init<int>())
        .def("num_row_groups", &Reader::num_row_groups)
        .def("fd_version", [](const Reader& r) {
            auto v = r.fd_version();
            return py::make_tuple(v[0], v[1], v[2], v[3], v[4]);
        })
        .def("schema", [](Reader& r) {
            auto* wrapped = arrow::py::wrap_schema(r.schema());
            if (!wrapped) throw py::error_already_set();
            return py::reinterpret_steal<py::object>(wrapped);
        })
        .def("group_compressed_bytes", &Reader::group_compressed_bytes)
        .def("group_num_rows", &Reader::group_num_rows)
        .def("metadata_memory_bytes", &Reader::metadata_memory_bytes)
        .def("stats_exclude_mask", [](Reader& r, py::dict q) {
            auto reg = region(q);
            py::gil_scoped_release release;
            return r.stats_exclude_mask(reg);
        })
        .def("read_row_group", [](Reader& reader, int group) {
            std::shared_ptr<arrow::Table> table;
            { py::gil_scoped_release release; table = reader.read(group); }
            auto* wrapped = arrow::py::wrap_table(table);
            if (!wrapped) throw py::error_already_set();
            return py::reinterpret_steal<py::object>(wrapped);
        })
        .def("verify", [](Reader& reader, int group, const std::vector<py::dict>& inputs, int64_t batch_size) {
            std::vector<Region> regions;
            for (const auto& input : inputs) regions.push_back(region(input));
            py::gil_scoped_release release;
            return reader.verify(group, regions, batch_size);
        }, py::arg("group"), py::arg("regions"), py::arg("batch_size") = 65536)
        .def("verify_screened", [](Reader& reader, int group, const std::vector<py::dict>& inputs,
                                   int64_t sample_rows, int64_t batch_size) {
            std::vector<Region> regions;
            regions.reserve(inputs.size());
            for (const auto& input : inputs) regions.push_back(region(input));
            py::gil_scoped_release release;
            return reader.verify_screened(group, regions, sample_rows, batch_size);
        }, py::arg("group"), py::arg("regions"), py::arg("sample_rows") = 256, py::arg("batch_size") = 2048)
        .def("execute_groups", [](Reader& reader, const std::vector<int>& groups,
                                  py::dict q, bool use_threads) {
            auto reg = region(q);
            std::shared_ptr<arrow::Table> table;
            { py::gil_scoped_release release; table = reader.execute_groups(groups, reg, use_threads); }
            auto* wrapped = arrow::py::wrap_table(table);
            if (!wrapped) throw py::error_already_set();
            return py::reinterpret_steal<py::object>(wrapped);
        }, py::arg("groups"), py::arg("query"), py::arg("use_threads") = true)
        .def("execute_indexed", [](Reader& reader, const std::string& path, py::tuple ver,
                                   py::dict q, const NativeCompiledIndex* index, bool use_threads) {
            auto v = version_from_tuple(ver);
            auto reg = region(q);
            std::pair<std::shared_ptr<arrow::Table>, ExecuteStats> res;
            { py::gil_scoped_release release; res = reader.execute_indexed(path, v, reg, index, use_threads); }
            auto* wrapped = arrow::py::wrap_table(res.first);
            if (!wrapped) throw py::error_already_set();
            return py::make_tuple(py::reinterpret_steal<py::object>(wrapped), res.second);
        }, py::arg("path"), py::arg("version"), py::arg("query"),
           py::arg("index") = nullptr, py::arg("use_threads") = true)
        .def("plan_indexed", [](Reader& reader, const std::string& path, py::tuple ver,
                                py::dict q, const NativeCompiledIndex* index) {
            auto v = version_from_tuple(ver);
            auto reg = region(q);
            std::vector<int> surviving;
            ExecuteStats st;
            { py::gil_scoped_release release; st = reader.plan_groups(path, v, reg, index, surviving); }
            return py::make_tuple(surviving, st);
        }, py::arg("path"), py::arg("version"), py::arg("query"), py::arg("index") = nullptr)
        .def("execute_selected", [](Reader& reader, const std::vector<int>& groups, py::dict q,
                                    bool take_materialize, bool batched, bool use_threads,
                                    bool sparse_decode) {
            auto reg = region(q);
            std::pair<std::shared_ptr<arrow::Table>, ExecuteStats> res;
            { py::gil_scoped_release release;
              res = reader.execute_selected(groups, reg, take_materialize, batched, use_threads, sparse_decode); }
            auto* wrapped = arrow::py::wrap_table(res.first);
            if (!wrapped) throw py::error_already_set();
            return py::make_tuple(py::reinterpret_steal<py::object>(wrapped), res.second);
        }, py::arg("groups"), py::arg("query"), py::arg("take_materialize") = true,
           py::arg("batched") = true, py::arg("use_threads") = true, py::arg("sparse_decode") = true);
}
