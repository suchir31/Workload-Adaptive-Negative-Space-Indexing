# Suchir's core demo - approximately three minutes

Run from the repository root after the README installation steps.

```sh
.venv/bin/python -m examples.demo
.venv/bin/python -m examples.selector_review
```

1. Explain the two-group sales example: group 0 contains USA/Laptop, USA/Phone,
   India/Phone. India and Laptop each occur, but India/Laptop does not. Group 1
   contains the actual India/Laptop row. Independent per-column presence cannot
   establish the missing combination in group 0.
2. Show the exact result `[{'country': 'India', 'product': 'Laptop'}]`. The baseline
   reads two groups; CertSkip reads one and skips one by certificate. The demo
   asserts full multiset equality and these counters. Ordinary string min/max
   pruning is not implemented, which should be stated if discussing the baseline.
3. Explain training: observed query -> exact absence verification -> packed proof
   -> full query containment -> selective read. Print the actual index byte count;
   it can vary with temporary path and platform. Do not promise lower wall time
   for this tiny demonstration.
4. Run the selector example: initial scores 10,6,4; after A, B drops to 1 while C
   stays at 4. A,C fits 200 bytes and saves 1400 unique units. The no-overlap policy
   picks A,B and double-counts 500 units in its raw score.
5. Close with the safety condition: verified absence plus full containment plus
   matching file identity. Persistence rescans proofs. State immutable-file scope.

The scripts use temporary data and clean it up automatically. For a dependency
error, follow README installation/build instructions and rerun; do not present a
previous run as a live success. Validation evidence is in `docs/handoff/`.

Suggested answers: greedy is not globally optimal; bytes are metadata estimates;
B0 still applies ordinary pruning; benchmark B2/B3 refresh offline, while CertSkip
sessions support epoch-based online refresh. Performance and competing-baseline
results are presented by their owners.
