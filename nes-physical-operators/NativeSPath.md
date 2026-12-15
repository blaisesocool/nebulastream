# Native S-PATH with window recomputation

This is a physical `Scan → NativeSPath → Emit` pipeline for one input and one worker. The [operator](src/NativeSPathPhysicalOperator.cpp) has no dependency on ADA. The [ADA baseline](WindowSPath.md) remains available for comparison. Both produce the complete set of distinct `(WINDOW_START, WINDOW_END, SRC, DST)` rows per window. Order within a window is unspecified. A nonempty accepted path back to its source counts.

## Running it

Use the repository's Linux development environment, with split test binaries. From a configured build the native targets require no external graph library.

```sh
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Debug -DNES_ENABLES_TESTS=ON -DNES_SPLIT_TEST_BINARIES=ON
cmake --build build --parallel 4 --target NativeSPathPipelineTest NativeSPathBenchmark
ctest --test-dir build/nes-physical-operators/tests -R NativeSPath --no-tests=error --output-on-failure
python3 nes-physical-operators/tests/benchmark_spath.py build/nes-physical-operators/tests/NativeSPathBenchmark results/native --native-stats
```

Set `NES_ADA_SOURCE_DIR` as described in the baseline notes to enable both implementations. The shared [test pipeline](tests/WindowSPathTestPipeline.hpp) selects the operator at build time. For a trace and generated MLIR, run one case with

```sh
NES_SPATH_DUMP=1 build/nes-physical-operators/tests/NativeSPathPipelineTest --gtest_filter='*Tumbling*Compiled'
```

## Invariants

* Input fields are non-null `SRC UINT32`, `DST UINT32`, `LABEL UINT8` and `TS UINT64`. Window size and slide are in milliseconds. Use `0 < slide <= size`. Windows are half-open. A watermark strictly past the end triggers them. Empty buffers and the final infinite watermark can close multiple windows. Late edges below the previous watermark are rejected.
* Only raw slices survive between overlapping windows. A local cursor writes into the current slice until it crosses a boundary or fills a block. It is reset on each input buffer. During close, the handler supplies a directory of input blocks. Traced writes maintain an order flag per input block. The close handler checks block boundaries. Ordered windows replay directly from immutable slice pages. Only disordered windows gather a private copy and run a traced stable merge sort. Full 64-bit event times preserve ties without the ADA adapter's ranking pass.
* Each replay skips labels unused anywhere in the DFA and inserts each relevant graph edge before probing the reverse index. The latest time wins for each distinct (source, destination, label). Each occurrence still triggers matching. Graph adjacency follows the first occurrence of each edge in reverse insertion order. Equal-priority traversal order and equal-quality parent choices can differ from ADA.
* Each root has at most one node per (vertex, DFA state). Its score is the largest possible minimum edge timestamp along a path to that node. Roots use infinity. For a new path, take the minimum of the parent's score and edge time. On strict improvement, change the parent and propagate through outgoing edges. The binary max-heap holds score snapshots and skips stale entries. Equal scores cannot cause infinite expansion. States without outgoing transitions are recorded but never queued. Each incoming label restricts the scan to the range of DFA source states that accept it.
* [PathDFA](include/NativeSPathPhysicalOperator.hpp) is fixed when constructing the operator. State zero is initial, and one non-initial accepting state is required. The default is `ab*c`. Transitions are specialised in the trace. There is no regex parser or SQL registration. The final node scan emits once per pair. No result vector, child list, subtree deletion or cross-window matcher survives.

## Storage and tracing

| Structure | Representation |
|---|---|
| Raw slices | One NES PagedVector per slice, 128 input records per block |
| Adjacency | One managed array of links to input records, indexed by source. Duplicates redirect the link to the latest occurrence inside this window only |
| Graph duplicates | A chained hash map keyed by source, destination and label, pointing at the existing adjacency record |
| Forest membership | A chained hash map keyed by vertex, state and root, pointing at a shared node ID |
| Reverse index | A chained hash map keyed by vertex and state, pointing at a list of exactly the matching tree nodes |
| Forest nodes and heap | Separate shared NES PagedVectors of 128-record blocks, with fixed-width typed access |

Node and edge IDs are one-based. Zero means absent. The four maps share one zeroed NES TupleBuffer of bucket heads. Let B be the number of input rows rounded up to a power of two, with a minimum of eight. Each graph map has B buckets. Each forest map has 2B buckets. Chains can exceed those estimates. A failed read leaves the slot empty. The collision links live on the records themselves. When replacing a list head, the new record inherits the old hash link and points to the old head through a separate same-key link. This keeps collision handling independent of the graph and tree lists. There is no per-root page. The directory of block addresses, slice metadata and query description use ordinary host containers. The actual records, map entries and sort buffers use the NES buffer provider. Dense graphs can still exhaust its budget. In particular, reachable product nodes can grow with the number of roots times vertices times DFA states.

`nautilus::region` partitions tracing while retaining the algorithm in generated code. Explicit runtime calls handle setup, slice and page acquisition, scheduling, window scratch allocation and release, and optional post-replay diagnostics. The specialised IdMap replaces the general ChainedHashMapRef in this operator. All key hashing, full-key comparisons, collision walks and index updates use Nautilus values. No runtime call is required for a map probe. Page addresses stay valid while the owning PagedVector is alive. The traced code refreshes its directory pointer whenever blocks grow.

## Validation and measurements

The [pipeline tests](tests/WindowSPathPipelineTest.cpp) exercise both execution modes and compare sorted output rows including multiplicity. Random windows use an independent Boolean transitive closure over b edges. Native observers check parents, reverse links, timestamp improvements and heap growth. The harness checks outstanding unpooled buffers after stop.

The benchmark uses the baseline's input generator, warm-up, window sizes and overlaps. `--native-stats` runs extra processes after the timed sweep. Each row in `state.csv` describes the final window of a separate diagnostic run. Startup includes setup and compilation. Probes count map operations, including insertions and empty probes. Scratch bytes count requested bucket and graph storage, any sorting arrays, and node and heap pages with their main buffers. Scratch pages count node/heap blocks. The two contiguous index and graph allocations are included in bytes only. Comparing with the original implementation is most useful in bytes because it also counted its map entry pages. These metrics exclude raw input slices, allocator overhead, address directories, JIT, and output buffers. Peak process RSS covers a different scope. The timed pipeline still maintains inexpensive counters but has no diagnostic observer installed.

For research comparisons use the same build profile, CPU and worker count. Report Debug numbers separately from optimized builds. The default synthetic eight-edge components bound fan-out. Use `--dense` with either executable for a second workload. Each group of 128 inputs has eight sources, a complete eight-vertex directed graph of b edges, eight destinations and six rounds of duplicate a edges with newer times. Both workloads yield one output pair per two inputs, so the dense case changes connectivity and propagation work while keeping output volume fixed.
