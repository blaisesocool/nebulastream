"""Run a reproducible window/overlap sweep in fresh Linux processes."""
import argparse
import csv
import hashlib
import json
import math
import os
from pathlib import Path
import random
from statistics import median
import subprocess
import tempfile


def write_csv(path, rows):
    with path.open("w", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=rows[0].keys())
        writer.writeheader()
        writer.writerows(rows)


def measure(executable, path, window, slide, edges, trial):
    subprocess.run([executable, str(window), str(slide), str(edges), path], check=True)
    with path.open(newline="") as stream:
        samples = list(csv.DictReader(stream))
    if len(samples) != edges // slide:
        raise ValueError("Unexpected number of measured windows")
    for i, row in enumerate(samples):
        if (int(row["window_end_ms"]) != 2 * (window + (4 + i) * slide)
                or int(row["pairs"]) != window // 2 or int(row["close_ns"]) <= 0
                or int(row["ingest_ns"]) <= 0):
            raise ValueError(f"Invalid sample {row}")
        row["trial"] = trial
    total = sum(int(s["ingest_ns"]) + int(s["close_ns"]) for s in samples)
    return samples, {
        "build": samples[0]["build"],
        "trial": trial,
        "window_edges": window,
        "slide_edges": slide,
        "overlap_pct": 100 * (window - slide) // window,
        "new_edges": edges,
        "windows": len(samples),
        "pairs": sum(int(s["pairs"]) for s in samples),
        "pipeline_ms": total / 1e6,
        "edges_per_s": edges * 1e9 / total,
        "peak_rss_mib": int(samples[0]["peak_rss_kib"]) / 1024,
    }


def summarize(trials, samples):
    closes = sorted(int(row["close_ns"]) / 1e6 for row in samples)
    rates = [row["edges_per_s"] for row in trials]
    first = trials[0]
    return {
        "build": first["build"],
        "window_edges": first["window_edges"],
        "slide_edges": first["slide_edges"],
        "overlap_pct": first["overlap_pct"],
        "trials": len(trials),
        "windows": len(samples),
        "pairs_per_window": first["window_edges"] // 2,
        "median_edges_per_s": round(median(rates), 1),
        "min_edges_per_s": round(min(rates), 1),
        "max_edges_per_s": round(max(rates), 1),
        "median_ingest_ms": round(median(int(s["ingest_ns"]) for s in samples) / 1e6, 4),
        "median_close_ms": round(median(closes), 4),
        "p95_close_ms": round(closes[math.ceil(0.95 * len(closes)) - 1], 4),
        "median_peak_rss_mib": round(median(t["peak_rss_mib"] for t in trials), 2),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("executable", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--edges", type=int, default=65536)
    parser.add_argument("--repetitions", type=int, default=5)
    parser.add_argument("--native-stats", action="store_true", help="Run extra untimed NativeSPathBenchmark diagnostics")
    parser.add_argument("--dense", action="store_true", help="Use shared dense b graphs and duplicate updates")
    parser.add_argument("--windows", nargs="+", type=int, default=[512, 2048, 8192])
    args = parser.parse_args()
    os.environ.pop("NES_SPATH_STATS", None)
    os.environ.pop("NES_SPATH_DENSE", None)
    if args.dense:
        os.environ["NES_SPATH_DENSE"] = "1"
    if not 0 < args.edges <= 10000000 or args.repetitions < 1:
        parser.error("Use positive repetitions and 1 to 10000000 measured edges")
    for window in args.windows:
        if not 0 < window <= 65536 or window % 512 or args.edges % window:
            parser.error("Window sizes must be multiples of 512 up to 65536 and divide --edges")
    args.output.mkdir(parents=True, exist_ok=True)
    if any((args.output / name).exists() for name in ("windows.csv", "trials.csv", "summary.csv", "run.json", "state.csv")):
        parser.error("Choose a fresh output directory to avoid overwriting a run")

    # Vary case order across trials to avoid systematically running large windows last.
    cases = [(w, w // factor) for w in sorted(set(args.windows)) for factor in (1, 2, 4)]
    rng = random.Random(42)
    trials, samples = [], {case: [] for case in cases}
    with tempfile.TemporaryDirectory() as tmp:
        for trial in range(1, args.repetitions + 1):
            order = cases.copy()
            rng.shuffle(order)
            for w, step in order:
                rows, result = measure(args.executable.resolve(), Path(tmp) / "trial.csv", w, step, args.edges, trial)
                trials.append(result)
                samples[w, step].extend(rows)
                print(f"Trial {trial}/{args.repetitions}   window {w:5}   slide {step:5}   "
                      f"{result['edges_per_s']:10,.0f} edges/s   {result['peak_rss_mib']:.1f} MiB peak", flush=True)

    summary = []
    for case in cases:
        group = [t for t in trials if (t["window_edges"], t["slide_edges"]) == case]
        summary.append(summarize(group, samples[case]))
    write_csv(args.output / "trials.csv", trials)
    write_csv(args.output / "windows.csv", [row for case in cases for row in samples[case]])
    write_csv(args.output / "summary.csv", summary)
    if args.native_stats:
        diagnostics = []
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "state.csv"
            for w, step in cases:
                subprocess.run([args.executable.resolve(), str(w), str(step), str(step), Path(tmp) / "extra.csv"],
                               env={**os.environ, "NES_SPATH_STATS": str(path)}, check=True)
                with path.open(newline="") as stream:
                    row, = csv.DictReader(stream)
                if int(row["window_edges"]) != w or int(row["slide_edges"]) != step:
                    raise ValueError(f"Unexpected diagnostic window {row}")
                diagnostics.append(row)
        write_csv(args.output / "state.csv", diagnostics)
    with args.executable.open("rb") as binary:
        digest = hashlib.file_digest(binary, "sha256").hexdigest()
    cpu = next((line.split(":", 1)[1].strip() for line in Path("/proc/cpuinfo").read_text().splitlines()
                if line.startswith("model name")), "unknown")
    metadata = dict(build=trials[0]["build"], cpu=cpu, executable_sha256=digest, backend="MLIR",
                    implementation=args.executable.name, native_stats=args.native_stats,
                    workers=1, batch_edges=128, warmup_windows=4, order_seed=42, query="ab*c",
                    workload="dense 128-edge components" if args.dense else "independent 8-edge components",
                    edges_per_trial=args.edges,
                    repetitions=args.repetitions, windows=args.windows, overlap_pct=[0, 50, 75])
    (args.output / "run.json").write_text(json.dumps(metadata, indent=2) + "\n")
    print("Window    Overlap    Edges/s    Median close ms    P95 close ms    Peak MiB")
    for row in summary:
        print(f"{row['window_edges']:6}   {row['overlap_pct']:7}%  {row['median_edges_per_s']:9,.0f}"
              f"  {row['median_close_ms']:17.3f}  {row['p95_close_ms']:14.3f}  {row['median_peak_rss_mib']:10.2f}")


if __name__ == "__main__":
    main()
