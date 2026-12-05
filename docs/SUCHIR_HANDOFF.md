# Suchir's core-finalization handoff to Madhurya

Prepared 2026-12-03. Implementation base: `690c93e`. This package contains the
existing source plus Suchir's reviewed core deliverables, executable demonstrations
and local validation evidence. Start here; install using the root README.

**Final update (2026-12-04):** the consolidated research results, final validation and
limitations are in [experiments/final/REPORT.md](experiments/final/REPORT.md). Connection
reuse commands for Madhurya are in [CONNECTION_REUSE.md](CONNECTION_REUSE.md).

## Completed deliverables

| Assignment | Submission |
| --- | --- |
| Review existing implementation | Clean starting working tree; tracked source reviewed; source-only archive excludes environments, binaries, caches and generated datasets. |
| Review selector and memory budget | `CORE_REPORT.md` explains benefit identity, marginal savings and accounting; `examples/selector_review.py` reproduces a hand calculation and boundary checks. |
| Freeze actual shared interfaces | `INTERFACES.md` records Python/C++ entry points, predicate subset, identity/error rules, B0-B3 and timing/byte definitions. |
| Core report sections | `CORE_REPORT.md`: architecture, selection, invariant and limitations, ready to incorporate into the joint report. |
| Core demonstration | `DEMO.md` plus `examples/demo.py`: asserts identical result multisets, two baseline reads versus one indexed read, and one certificate skip. |
| Prepare integration | `INTEGRATION.md` gives owner-specific review criteria and final validation commands; PROJECT_PLAN.md records revised allocation. |
| Execution optimizations | `experiments/performance/REPORT.md`: late materialization, sparse decoding, batched reads and cost-aware DuckDB bypass, each switchable; same-run before/after results and benchmark commands for Madhurya. |
| Pre-freeze evaluation | `experiments/freeze/REPORT.md`: greedy selection scalability, end-to-end integration under workload shift, the freeze verdict and handover commands. |

The core selector required no algorithm change based on this review. Demo
assertions and a separate selector demonstration were added; CI now runs the
selector demonstration. The existing 40-test suite was not replaced or presented
as Krishna's expanded correctness deliverable.

## Validation and reproduction

Local fresh CMake configure/build succeeded. All 40 Python tests and the native
CTest target passed after rebuilding. Both demonstrations passed. Evidence and
exact environment versions are in `handoff/python-tests.txt`, `native-tests.txt`,
`demo.txt`, `selector.txt`, and `environment.txt`. The existing benchmark smoke
check is summarized in `handoff/benchmark-smoke.txt`; it is not a performance study.

```sh
python -m pytest -q
python -m examples.demo
python -m examples.selector_review
cmake -S . -B build/cmake -DPython_EXECUTABLE="$(command -v python)"
cmake --build build/cmake --parallel 2
ctest --test-dir build/cmake --output-on-failure
```

README contains dependency installation steps. Local execution used preinstalled
dependencies with a fresh native build; a fresh network dependency install and
remote Linux/macOS CI are not verified here. Arrow emitted sandbox cache/CPU
introspection warnings in this environment; the reported checks still completed.
Timing values from this environment should not be used as performance claims.

## Publication and final team gates

The remote main branch was checked before publication and matched implementation
base `690c93e`. The user authorized committing and pushing this handoff to main.
The submission archive includes source hashes. Publication does not establish
passing remote CI or completion of teammate integration; verify those separately.

Madhurya owns expanded experiment automation, profiling and evaluation. Krishna
owns the competing baseline, expanded correctness work and related work. Their
completed PRs are not available in this workspace. Suchir's integration review
and final merged CI are pending those submissions. These are team-dependent
release gates, not completed results.

## Ready-to-copy submission message

Madhurya, attached is my CertSkip core-finalization package. It includes the
architecture, selection and correctness report sections; frozen Python/C++ APIs
and B0-B3 metric definitions; a checked core demo; and the hand-calculated overlap
example. The rebuilt implementation passes all 40 existing Python tests and the
native test target. Please start with docs/SUCHIR_HANDOFF.md and use
docs/INTERFACES.md for the benchmark integration contract. Your performance work
and Krishna's baseline/tests remain separate owner contributions; I will review
and integrate the completed PRs and rerun the final merged checks when available.
