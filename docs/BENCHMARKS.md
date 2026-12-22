# Benchmarks

Every number on this page comes from the raw files in `bench/results/`, produced by the scripts in `bench/`. Nothing here was estimated or copied from elsewhere. The numbers describe **one laptop on one evening** (2026-12-20), not Weir in general. A later build was only compared with the earlier one, not measured again in absolute terms ([regression check](#regression-check-after-the-independent-review-2026-12-22)). No comparison with other systems was made, and none should be drawn from these figures.

## Environment

| | |
|---|---|
| Machine | Laptop, 13th Gen Intel Core i5-1335U (2 performance + 8 efficiency cores, 12 logical CPUs), 16 GiB RAM |
| OS | Windows 11 Pro (10.0.26300) |
| Toolchain | rustc 1.100.1, `cargo build --release` (default release profile: opt-level 3, no LTO, `codegen-units` default) |
| Harness | Python 3.12.10, standard library only |
| Binary SHA-256 | `3cda500ed4edea9301626fb28d44c8e260ae02d7b7c3ad4c8e9b0d93c90ee0e2` |
| Code state | Built on 2026-12-20 from the working tree that became commit `88ebce1`. The commit differs from the benchmarked build in one change: the accounting check gained two comparisons, run once at the end of a run. The fixes after the independent review (up to `5d91268`) came later and are not in this build. The binary hash identifies the build. |
| Not controlled | CPU frequency scaling, power plan, thermal state, background processes (the desktop session was in use), the antivirus scanner, which core types the OS scheduled threads on |

## Workloads

| Name | Config | Data | What it measures |
|---|---|---|---|
| W1 | `bench/configs/w1.toml` | clean | Decode, validate, dedup, watermark; every accepted reading written to `accepted.jsonl`. No windows. |
| W2 | `bench/configs/w2.toml` | clean | W1 without `accepted.jsonl`, plus a 1-minute tumbling window per (device, sensor) |
| W3 | `bench/configs/w3.toml` | clean | 5-minute sliding window with a 1-minute slide (each reading in 5 windows), DQ fields, two alerts |
| W4 | `bench/configs/w3.toml` | faulty | W3 on data with disorder, ~1% duplicates and ~0.5% invalid lines, plus heavy-tail delays |
| E1-N1, E1-N1000 | `bench/configs/w2_n*.toml` | clean | W2 with the watermark recomputed every 1 or 1000 readings instead of every 100 |

Input: `weir gen --events 1000000 --devices 1000 --seed 42`. That is 1,000 devices × 4 sensors = 4,000 streams, one reading per stream per second of event time. The clean file is 151 MB; the faulty file is 155 MB and has 1,014,649 lines. Both files are hashed in `manifest.json`. All other settings are the defaults (`batch_max_records = 512`, `channel_capacity = 16`, `block`, B = 5 s, N = 100, H = 60 s), and the clock is fixed.

## Method

### Throughput (`bench/run_throughput.py`)

1. Generate the input files once.
2. Run one **unrecorded warm-up round** of every workload. In a calibration run without warm-up, the first run of a freshly built binary took about 3× longer (0.9 s instead of 0.3 s at 100k lines). The cause was not investigated; the antivirus scanner is a guess.
3. Run 5 measured rounds. Each round runs every workload once, in the same order, so a slow period of the machine affects all workloads rather than one.
4. Every run is a new process reading the file from the OS page cache, since the file was just generated or read. Throughput is lines in ÷ the process's wall time measured by the harness, which includes process start and writing the output files. The engine's own `wall_time_ms` is listed next to it.
5. Peak memory is the process's **peak working set** (`GetProcessMemoryInfo`), read after it exits. This is resident memory, not heap usage.

### Latency (`bench/run_latency.py` → `weir bench-latency`)

- **Open loop.** The source sends small batches at a fixed schedule for the target rate, whatever the pipeline is doing. Each record's latency is measured from its **scheduled** send time to the moment the sink has written it into its output buffer (not to disk). If the source falls behind its schedule, that delay counts as latency (no coordinated omission).
- **W1 configuration only.** Clean data is generated in memory, so no file I/O is involved.
- **The first 2 s are a warm-up and are discarded**, then samples are kept for 8 s.
- **Generator lag.** If the source's own lag behind schedule exceeds 5 ms, the run is marked *not kept up*. Its percentiles then describe a growing backlog, not a steady state.
- **Repetitions.** 3 runs per rate, interleaved across rates.

## Raw results: throughput (`bench/results/throughput-2026-12-20/`)

| Workload | Rep | Lines | Process wall (s) | Lines/s | Engine wall (ms) | Peak working set (MiB) | Source edge full / sends | Source blocked (ms) |
|---|---|---|---|---|---|---|---|---|
| W1 | 1 | 1,000,000 | 3.455 | 289,419 | 3442 | 73.2 | 1938 / 1955 | 3106 |
| W2 | 1 | 1,000,000 | 3.465 | 288,617 | 3448 | 74.7 | 1937 / 1955 | 3141 |
| W3 | 1 | 1,000,000 | 3.753 | 266,418 | 3735 | 82.0 | 1937 / 1955 | 3346 |
| W4 | 1 | 1,014,649 | 4.204 | 241,353 | 4187 | 76.6 | 1966 / 1983 | 3710 |
| E1-N1 | 1 | 1,000,000 | 3.772 | 265,111 | 3750 | 75.0 | 1937 / 1955 | 3447 |
| E1-N1000 | 1 | 1,000,000 | 3.416 | 292,740 | 3402 | 75.1 | 1931 / 1955 | 2981 |
| W1 | 2 | 1,000,000 | 3.414 | 292,894 | 3397 | 72.5 | 1938 / 1955 | 3064 |
| W2 | 2 | 1,000,000 | 3.557 | 281,120 | 3538 | 74.6 | 1937 / 1955 | 3226 |
| W3 | 2 | 1,000,000 | 3.632 | 275,346 | 3617 | 81.9 | 1937 / 1955 | 3270 |
| W4 | 2 | 1,014,649 | 3.957 | 256,445 | 3941 | 77.4 | 1965 / 1983 | 3483 |
| E1-N1 | 2 | 1,000,000 | 3.794 | 263,567 | 3778 | 75.0 | 1938 / 1955 | 3489 |
| E1-N1000 | 2 | 1,000,000 | 3.405 | 293,694 | 3385 | 74.9 | 1936 / 1955 | 2963 |
| W1 | 3 | 1,000,000 | 3.460 | 289,001 | 3445 | 72.7 | 1936 / 1955 | 3099 |
| W2 | 3 | 1,000,000 | 3.550 | 281,690 | 3535 | 74.7 | 1937 / 1955 | 3232 |
| W3 | 3 | 1,000,000 | 3.659 | 273,314 | 3642 | 81.9 | 1937 / 1955 | 3295 |
| W4 | 3 | 1,014,649 | 3.979 | 254,975 | 3964 | 76.4 | 1965 / 1983 | 3502 |
| E1-N1 | 3 | 1,000,000 | 3.782 | 264,396 | 3760 | 75.3 | 1937 / 1955 | 3464 |
| E1-N1000 | 3 | 1,000,000 | 3.384 | 295,500 | 3368 | 74.7 | 1937 / 1955 | 2954 |
| W1 | 4 | 1,000,000 | 3.469 | 288,276 | 3454 | 73.0 | 1938 / 1955 | 3118 |
| W2 | 4 | 1,000,000 | 3.497 | 285,951 | 3482 | 74.5 | 1936 / 1955 | 3168 |
| W3 | 4 | 1,000,000 | 3.611 | 276,947 | 3597 | 81.8 | 1937 / 1955 | 3241 |
| W4 | 4 | 1,014,649 | 3.922 | 258,714 | 3907 | 78.1 | 1965 / 1983 | 3444 |
| E1-N1 | 4 | 1,000,000 | 3.808 | 262,612 | 3792 | 74.5 | 1937 / 1955 | 3493 |
| E1-N1000 | 4 | 1,000,000 | 3.394 | 294,655 | 3378 | 74.8 | 1934 / 1955 | 2972 |
| W1 | 5 | 1,000,000 | 3.476 | 287,712 | 3460 | 72.6 | 1937 / 1955 | 3123 |
| W2 | 5 | 1,000,000 | 3.526 | 283,567 | 3512 | 74.8 | 1935 / 1955 | 3221 |
| W3 | 5 | 1,000,000 | 3.647 | 274,190 | 3627 | 81.7 | 1932 / 1955 | 3285 |
| W4 | 5 | 1,014,649 | 3.905 | 259,827 | 3888 | 77.0 | 1965 / 1983 | 3437 |
| E1-N1 | 5 | 1,000,000 | 3.779 | 264,592 | 3764 | 75.0 | 1937 / 1955 | 3468 |
| E1-N1000 | 5 | 1,000,000 | 3.392 | 294,811 | 3379 | 75.1 | 1929 / 1955 | 2974 |

## Summary: throughput

| Workload | Median lines/s | Min | Max | Median peak MiB | ingest→windows messages | Peak live windows | Dedup peak entries |
|---|---|---|---|---|---|---|---|
| W1 | 289,001 | 287,712 | 292,894 | 72.7 | 21,877 | — | 260,241 |
| W2 | 283,567 | 281,120 | 288,617 | 74.7 | 21,877 | 1m: 8,000 | 260,241 |
| W3 | 274,190 | 266,418 | 276,947 | 81.9 | 21,877 | 5m_by_1m: 24,000 | 260,241 |
| W4 | 256,445 | 241,353 | 259,827 | 77.0 | 12,441 | 5m_by_1m: 24,000 | 260,007 |
| E1-N1 | 264,396 | 262,612 | 265,111 | 75.0 | 251,645 | 1m: 8,000 | 260,150 |
| E1-N1000 | 294,655 | 292,740 | 295,500 | 74.9 | 3,940 | 1m: 8,000 | 261,140 |

## Raw results: latency (`bench/results/latency-2026-12-20/`)

| Rate (records/s) | Rep | Samples | p50 µs | p90 µs | p99 µs | p99.9 µs | max µs | Generator lag max (ms) | Kept up |
|---|---|---|---|---|---|---|---|---|---|
| 10,000 | 1 | 80,000 | 27.1 | 46.2 | 106.4 | 295.9 | 796.5 | 0.67 | yes |
| 10,000 | 2 | 80,000 | 27.9 | 56.8 | 108.4 | 220.7 | 876.2 | 0.78 | yes |
| 10,000 | 3 | 80,000 | 26.5 | 41.1 | 117.6 | 418.1 | 1924.5 | 0.72 | yes |
| 50,000 | 1 | 400,000 | 33.3 | 51.5 | 162.9 | 723.0 | 6030.5 | 4.86 | yes |
| 50,000 | 2 | 400,000 | 33.8 | 52.3 | 158.8 | 337.5 | 1456.3 | 0.53 | yes |
| 50,000 | 3 | 400,000 | 28.8 | 44.2 | 156.4 | 395.9 | 1156.8 | 0.65 | yes |
| 100,000 | 1 | 800,000 | 38.5 | 144.7 | 374.9 | 1106.2 | 1965.7 | 1.33 | yes |
| 100,000 | 2 | 800,000 | 62.7 | 215.3 | 721.9 | 2842.2 | 4946.1 | 2.52 | yes |
| 100,000 | 3 | 800,000 | 91.2 | 666.0 | 6297.4 | 9638.2 | 10873.5 | 2.89 | yes |
| 200,000 | 1 | 1,600,000 | 272.6 | 496.0 | 1354.2 | 2860.8 | 3708.9 | 2.58 | yes |
| 200,000 | 2 | 1,600,000 | 257.8 | 512.9 | 2248.4 | 7917.9 | 8574.3 | 2.24 | yes |
| 200,000 | 3 | 1,600,000 | 353.1 | 741247.9 | 845565.5 | 851024.1 | 852241.9 | 808.02 | **no** |

## Observations

1. **The ingest stage (T2) limits throughput.** In every run, the source found the source→ingest edge full on about 99% of its sends, and spent about 3.0–3.7 s of a 3.4–4.2 s run waiting on it. The ingest→windows edge was never full in W1–W4. T2 decodes JSON into a `serde_json::Value`, applies the validation rules, and maintains the key budget, dedup and watermark. **Which of these dominates is unknown:** no profile has been taken. This is the first thing to measure before optimising anything.
2. **Window work costs a little, not nothing.** W3 has five window assignments per reading; it is about 5% slower than W1 (median 274k vs 289k lines/s), and W2 about 2% slower. W3 adds no backpressure on T2, so how this cost reaches the total is not established. Candidates: the end-of-input firing of 24,000 windows, which happens after the source has finished; CPU sharing between threads on a hybrid CPU. Unresolved.
3. **Faulty data (W4) is about 6% slower than W3 per line.** The cause is also not established. Candidates: the dead-letter path, late readings, and duplicates written through the whole pipeline.
4. **Watermark frequency matters (ADR 0002).**

   | N | ingest→windows messages | Median throughput vs N = 100 |
   |---|---|---|
   | 1 | 251,645 | −6.8% |
   | 100 (W2) | 21,877 | — |
   | 1000 | 3,940 | +3.9% |

   Every watermark advance flushes the current batch, so at N = 100 the effective batch is about 100 records, not 512. This measures the cost recorded in LIMITATIONS item 14. N also changes *when* windows fire, so it is a semantic setting, not a free tuning knob.
5. **Peak working set was 73–82 MiB.** Dedup state peaked at about 260,000 entries. That matches 4,000 streams × (H + B = 65 s) × 1 reading/s. How much of the resident memory each structure uses was not measured.
6. **Latency at 10k and 50k records/s:** median 27–34 µs, p99 0.11–0.16 ms. Within each rate, the three runs agree with each other.
7. **Latency at 100k/s and above is unstable on this machine.** At 100k/s, p99 ranged from 0.37 ms to 6.3 ms across three runs. At 200k/s, one run of three fell behind its schedule (generator lag 808 ms) and is invalid as a steady-state measurement. The other two had p99 values of 1.4 and 2.2 ms. The pipeline's file throughput is about 290k lines/s, so 200k/s is close to saturation. The variance at 100k/s is unexplained. Scheduling on a hybrid CPU with uncontrolled background load is a plausible cause, not a verified one.

## Regression check after the independent review (2026-12-22)

**Question:** did the fixes made after the review (`88ebce1` → `5d91268`) slow the engine down? **This is not a new measurement of absolute speed.** Other software was using the laptop throughout, and the speed of the same build and workload varied by more than a factor of two within minutes, so these figures must not be compared with the tables above. For the same reason the 1M-line suite was started but not completed.

**Method.** Both commits were built with the same toolchain (rustc 1.100.1) and run in turn with the scripts in `bench/`: 10 pairs per workload at 100,000 lines, order reversed every other pair, after one discarded round per build. Each ratio compares two runs made within seconds of each other. Raw data: `bench/results/paired-2026-12-22/`.

| Build | Binary SHA-256 |
|---|---|
| `88ebce1` (rebuilt, so not the binary of 2026-12-20) | `fef6f2bef921a4561deed7456dda857c5c0818ccccddcf186d345ebb501fac43` |
| `5d91268` | `99525414aabf244afd8a705d551d7e6e68791f75fe5dfd49466651d18b66898c` |

| Workload | Throughput `5d91268` / `88ebce1`: median ratio | Range over 10 pairs | Pairs in which `5d91268` was faster |
|---|---|---|---|
| W1 | 0.943 | 0.74–1.39 | 4 |
| W2 | 1.031 | 0.77–1.44 | 7 |
| W3 | 0.983 | 0.94–1.14 | 3 |
| W4 | 0.998 | 0.81–1.27 | 5 |
| E1-N1 | 1.042 | 0.85–1.41 | 6 |
| E1-N1000 | 1.010 | 0.98–1.38 | 6 |

- **Throughput:** no slowdown is visible. The medians fall on both sides of 1, and the spread between pairs is much larger than any difference between the builds. A change of a few percent could not be detected this way.
- **Peak working set:** the same for both builds, within 0.2 MiB per workload.
- **Latency: inconclusive.** Of 6 runs per build at 10,000 and 50,000 records/s, `88ebce1` kept up with its schedule in 4 and `5d91268` in 1. With this load, that says little about either build. A longer repeat at 10,000/s the same afternoon (raw output not kept) did not separate them either. The latency figures of 2026-12-20 have not been confirmed for the current code.

## What these results do not show

- Behaviour on Linux, on a desktop or server CPU, or with pinned cores and a fixed frequency.
- Latency of window results. Only per-record W1 latency was measured.
- TCP ingestion throughput.
- Memory behaviour at high key cardinality (planned workload W5).
- Any comparison with Flink, Kafka Streams, Arroyo or other systems. None was run.

## Reproduce

```sh
cargo build --release
python -I bench/run_throughput.py --events 1000000 --devices 1000 --reps 5 --workloads W1,W2,W3,W4,E1-N1,E1-N1000
python -I bench/run_latency.py --rates 10000,50000,100000,200000 --reps 3
```

Each script writes a new folder under `bench/results/` containing `manifest.json` (machine, toolchain, binary and input hashes), the raw per-run data and a summary. Close other applications, plug in the laptop, and compare medians *and* ranges, never single runs.
