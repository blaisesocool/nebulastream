# S-PATH window baseline

This is a physical pipeline for one ordered input and one worker. It uses
ADA query 5 (`ab*c`). There is no SQL registration. Build the pipeline as in
[WindowSPathPipelineTest.cpp](tests/WindowSPathPipelineTest.cpp).

## Read the code

1. [WindowSPathPhysicalOperator.cpp](src/WindowSPathPhysicalOperator.cpp)
   buffers each edge in a NebulaStream time slice. As with MEDIAN, the input
   phase does no matching. The window size and slide are in milliseconds.
   Set them equal for tumbling windows.
2. At buffer close, the input watermark advances the engine's
   `DefaultTimeBasedSliceStore`. A window `[start, end)` fires when the
   watermark is strictly greater than `end`. Send an infinite watermark at
   end of stream. One buffer can close several windows or none.
3. `nextWindow()` copies all the raw edges for one ready window into a vector.
   [AdaSPath.cpp](src/AdaSPath.cpp) creates a fresh automaton, graph, sink
   and S-PATH forest. It replays every edge, reads the accepted endpoint
   pairs and destroys those four objects on return. ADA uses 32-bit times,
   so the adapter ranks the timestamps inside each window, preserving order
   and ties. The engine retains the original timestamps.
4. The operator emits all distinct pairs, then clears the result before the
   next window. A window with no matches contributes zero rows. The engine
   retains raw slices needed by overlapping windows. No partial paths,
   graph indexes or previous result sets are reused.

The difference from scalar MEDIAN is that a window can produce many rows.
`nautilus::invoke` calls ordinary C++ from both interpreted and compiled
pipelines. The baseline uses standard vectors and ADA's own allocations.
A native version can use the same test cases and change how the window and
matcher are stored.

## Example

Input fields are non-null `SRC UINT32`, `DST UINT32`, `LABEL UINT8` (ASCII
97, 98, 99) and `TS UINT64`. ADA uses unsigned 32-bit vertices.
For size 10 and slide 5, use the following edges.

| SRC | DST | LABEL | TS |
| --- | --- | --- | --- |
| 1 | 2 | a | 5 |
| 2 | 3 | b | 6 |
| 3 | 4 | c | 7 |
| 3 | 8 | c | 11 |

Expected output, with 64-bit window bounds and 32-bit vertices, in any
order within a window.

| WINDOW_START | WINDOW_END | SRC | DST |
| --- | --- | --- | --- |
| 0 | 10 | 1 | 4 |
| 5 | 15 | 1 | 4 |
| 5 | 15 | 1 | 8 |

The pair (1, 4) appears twice because each window is evaluated independently.
The window [10, 20) only contains the final c edge, so it emits nothing.

## Build and run

Use the NebulaStream Linux development environment from the repository root.
The dependency is an external, unmodified checkout of
[ADA](https://github.com/maurofama99/ada/tree/2b766c2c0b3a34deea5957083e2044fb5f3ec878/code/source).
The commands below assume a new sibling directory for ADA.

```sh
git clone https://github.com/maurofama99/ada.git ../ada
git -C ../ada checkout --detach 2b766c2c0b3a34deea5957083e2044fb5f3ec878
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Debug \
  -DNES_ENABLES_TESTS=ON -DNES_SPLIT_TEST_BINARIES=ON \
  -DNES_ADA_SOURCE_DIR="$PWD/../ada/code/source"
cmake --build build --target WindowSPathPipelineTest --parallel 4
ctest --test-dir build/nes-physical-operators/tests -R WindowSPath --no-tests=error --output-on-failure
```

Leave `NES_ADA_SOURCE_DIR` empty to disable the baseline. The test target
runs Scan → WindowSPath → Emit in interpreted and compiled modes.

## Measure the compiled pipeline

[WindowSPathBenchmark.cpp](tests/WindowSPathBenchmark.cpp) and the pipeline tests
use [the same Scan → WindowSPath → Emit setup](tests/WindowSPathTestPipeline.hpp).
The benchmark runs on Linux with one worker. It needs Python 3.11+ for the
sweep. For performance comparisons, use the same machine and build profile
for both implementations. The following commands build the project's optimized
Benchmark profile in a separate directory.

```sh
cmake -S . -B build-bench -G Ninja -DCMAKE_BUILD_TYPE=Benchmark \
  -DNES_ENABLES_TESTS=ON -DNES_SPLIT_TEST_BINARIES=ON \
  -DNES_ADA_SOURCE_DIR="$PWD/../ada/code/source"
cmake --build build-bench --target WindowSPathPipelineTest WindowSPathBenchmark --parallel 4
ctest --test-dir build-bench/nes-physical-operators/tests -R WindowSPath --no-tests=error --output-on-failure
python3 nes-physical-operators/tests/benchmark_spath.py \
  build-bench/nes-physical-operators/tests/WindowSPathBenchmark results/baseline
```

For a quick check, use an existing Debug build and append
`--edges 8192 --repetitions 1` to the Python command. Keep Debug results
separate from optimized measurements. Without the Python sweep, the executable
accepts one case as `WINDOW_EDGES SLIDE_EDGES MEASURED_EDGES OUTPUT.csv`.

### Workload

The default sweep tests 512, 2,048 and 8,192 edges per window, each with
0%, 50% and 75% overlap. For each of five repetitions the runner shuffles
the nine cases with a reproducible seed. Each case starts a fresh process,
warms up four windows and measures 65,536 **new** edges. The warm-up fills
the first window, so every measured interval ingests exactly one slide.
The run stops after the last complete window without timing a partial drain.

Every eight edges introduce an independent component with two sources, a
shared chain of b edges, a b loop, two destinations and a distractor.
Each component yields four pairs. This deliberately bounds fan-out as window
size grows. Dense graphs, skew and real datasets can give different results.

Events arrive every two milliseconds of simulated time. For a window of
W edges the configured size is 2W ms. Each input buffer contains 128 edges.
An empty buffer advances the watermark just past the window end to trigger
one recomputation. The driver checks the output count and samples window
bounds from each nonempty output buffer outside the timed interval.

### Reading the results

- `windows.csv` records input processing time and window close time in
  nanoseconds. Close time includes slice combination, ADA graph construction,
  replay, pair emission and cleanup. The timer wraps each `stage.execute`
  call. It excludes data generation, pipeline compilation, output inspection
  and file I/O.
- `trials.csv` reports new input edges divided by the summed input and
  close times. Overlap of 75% replays four edges for each new edge on
  average in steady state. Replayed edges do not inflate throughput.
- `summary.csv` reports the median and range of trial throughput, the
  median and nearest-rank p95 of all measured close times for each case,
  and the median of process peak RSS values. Peak RSS covers the whole
  process including the engine, compilation, warm-up and output buffers.
  It cannot isolate the matcher’s memory usage.
- `run.json` records the workload, CPU, build profile and executable hash.
  Choose a new output directory for each run to preserve past measurements.
