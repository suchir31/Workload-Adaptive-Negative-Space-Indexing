# Core integration review and release gate

Suchir reviews completed teammate changes. No teammate PRs are bundled or claimed
as merged in this handoff. Review defects go back to the owning teammate.

| Owner | Expected submission | Review focus |
| --- | --- | --- |
| Madhurya | Configurable benchmarks, profiling evidence, justified optimization if any, shift traces, raw results/graphs, evaluation text | Same data/query sequence/budgets; timing and byte definitions; no unsupported speedup claims; results tied to source revision |
| Krishna | Competing pair-equality Bloom baseline, randomized/edge tests, fixes, maintenance metrics, cited related work | No false-negative pruning; equality-only dispatch; duplicates preserved; stale/corrupt state; consistent accounting |

For each PR, record its URL/revision, owner, checks, compatibility findings and
review outcome in PROJECT_PLAN.md. Confirm changes respect `docs/INTERFACES.md`;
agree and document any intentional interface change before integration. Require
reproduction commands and actual outputs. Review any native changes for snapshot,
containment and budget invariants. Do not treat passing tests as remote CI status.

After accepted PRs are merged, run:

```sh
python -m pip install -e '.[test,plot]' cmake pybind11
python -m pytest -q
python -m examples.demo
python -m examples.selector_review
cmake -S . -B build/cmake -DPython_EXECUTABLE="$(command -v python)"
cmake --build build/cmake --parallel 2
ctest --test-dir build/cmake --output-on-failure
certskip benchmark --repeats 5 --budgets 2048 --groups 4 --group-size 30 --output results/integration.json --plot results/integration.png
```

Require Linux/macOS CI on that merged revision. Have Madhurya rerun final
experiments and record that revision with raw results/config/environment; have
Krishna confirm competing-baseline support and correctness evidence. Confirm
report claims agree with measurements and all owners approve their sections.
Only then mark the team release complete. The small command above is a smoke
check and does not replace the performance owner's full experiment matrix.
