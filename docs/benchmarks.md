# Engine benchmarks

Every number on this page was measured on the machine below with the exact
commands shown. Nothing is estimated or taken from elsewhere. Laptop
measurements are noisy, so each benchmark repeats its runs and reports the
**median**, and the individual runs are listed so you can see the spread.

## Environment

| | |
|---|---|
| Machine | Apple M5 (10 cores), 16 GB RAM |
| OS | macOS 26.5 (Darwin 25.5.0, arm64) |
| Compiler | Apple clang 17.0.0 (clang-1700.0.13.5) |
| Build | CMake `Release` (`-O3 -DNDEBUG`); `bench_orderbook` and `bench_parse` add `-O3 -DNDEBUG` explicitly |
| Timer | `std::chrono::steady_clock`, measured resolution **41 ns** |
| Conditions | normal desktop session, other apps running, no CPU pinning (macOS doesn't support it) |

Build everything first:

```sh
cmake -S engine -B engine/build -DCMAKE_BUILD_TYPE=Release
cmake --build engine/build -j
```

"Before" means the code at commit `bf1245c` (end of Phase 3): a
`std::map<price, std::list<Order>>`-style book, the hand-rolled JSON
scanner, and iostream I/O in the replay tool.

## 1. Order book: `bench_orderbook`

`engine/bench/bench_orderbook.cpp` feeds 5,000,000 pre-generated operations
straight into the book (no parsing, no network). The mix is 50% new limit
orders (about 20% marketable), 40% cancels and 10% modifies, on a random-walk
mid price, with at most 20,000 orders outstanding. It runs the old book
(`engine/bench/MapOrderBook.h`, the pre-Phase-4 design kept for comparison)
and the current `OrderBook.h` on the **same** workload, alternating 5 times
each, and checks that both did identical work (fill count, filled quantity
and resting orders all match).

```sh
./engine/build/bench_orderbook 5000000 42 5
```

Two invocations, back to back:

| | throughput (median) | ns/op | p50 | p99 | p99.9 | max |
|---|---|---|---|---|---|---|
| before: `std::map` book, run 1 | 22.08 M ops/s | 45.3 | 42 ns | 125 ns | 209 ns | 471,625 ns |
| **after: flat array book, run 1** | **89.57 M ops/s** | **11.2** | 0 ns | 42 ns | 42 ns | 12,917 ns |
| before: `std::map` book, run 2 | 21.93 M ops/s | 45.6 | 42 ns | 125 ns | 208 ns | 25,875 ns |
| **after: flat array book, run 2** | **87.26 M ops/s** | **11.5** | 0 ns | 42 ns | 42 ns | 13,167 ns |

Speedup in throughput: **4.06×** and **3.98×**. Both books did identical
work in both runs: 1,343,602 fills, 33,753,202 shares filled, 9,192 orders
resting at the end.

Individual runs for run 1, in M ops/s: before 22.0 19.6 23.0 22.5 22.1;
after 89.8 83.9 89.6 82.3 90.1. An earlier session built with plain
`c++ -O3` measured a 3.74× median, including one 17.2 M ops/s outlier run
for the new book. Expect roughly ±10% between sessions and an occasional
very slow single run.

**Noise check (A/A).** Before the new book existed, the same harness ran
the map book against itself: medians of 21.45 and 21.47 M ops/s (1.00×),
with single runs between 18.6 and 22.6. Differences under about 10% between
two medians are therefore not meaningful here.

**How to read the latency columns.** Latencies are timed per operation, and
the timer has 41 ns resolution, so p50 = 0 ns means "below one timer tick",
not zero. The new book's p99 and p99.9 both sit at a single tick. The
throughput column, which is wall time over 5M ops, is the reliable
comparison. The `max` column is dominated by OS preemption.

What changed in the book (Phase 4): price levels live in a flat array
indexed by tick, with a 64-bit occupancy bitmap per 64 ticks so the next
best price is found with `clz`/`ctz`. The best bid and best ask are cached,
so reading them is O(1). Orders are pooled 64-byte objects linked into
intrusive FIFO lists, and an open-addressing id index replaces `std::map` /
`std::unordered_map`. Fills go into a reused buffer, so nothing allocates on
the matching path. Prices outside `[ENGINE_MIN_PRICE, ENGINE_MAX_PRICE]`
(default $0.01 to $2000.00) are rejected with `price_out_of_range`.

## 2. Message parser: `bench_parse`

`engine/bench/bench_parse.cpp` times `protocol::parse()` over a corpus of
20,000 real wire messages, cycling through it to 2,000,000 parses per run,
5 runs, reporting the median.

```sh
python engine/bench/make_corpus.py /tmp/c_parse.jsonl --symbols 4 --ticks 2000 --seed 5 --limit 20000
./engine/build/bench_parse /tmp/c_parse.jsonl 2000000 5          # current: SAX parser

# comparisons (same source file, different parser)
c++ -std=c++17 -O3 -DNDEBUG -DBENCH_PARSE_DOM -I engine -I engine/build/_deps/nlohmann_json-src/include \
    engine/bench/bench_parse.cpp -o /tmp/bp_dom                    # nlohmann DOM parser
mkdir -p /tmp/old && for f in Protocol.h OrderBook.h MemoryPool.h; do git show bf1245c:engine/$f > /tmp/old/$f; done
c++ -std=c++17 -O3 -DNDEBUG -I /tmp/old engine/bench/bench_parse.cpp -o /tmp/bp_old   # old hand-rolled scanner
```

Two rounds:

| parser | round 1 (median ns/msg) | round 2 | msgs/s (round 1) | strict? |
|---|---|---|---|---|
| before: hand-rolled scanner | 693.3 | 703.3 | 1.44 M | no (see below) |
| nlohmann/json, DOM (`json::parse`) | 1112.3 | 1090.4 | 0.90 M | yes |
| **after: nlohmann/json, SAX (`json::sax_parse`)** | **516.8** | **527.7** | **1.93 M** | yes |

All three accept 100% of this corpus and produce the same checksum. The
first nlohmann version built a DOM and was about 1.6× **slower** than the
old scanner. Replacing it with a SAX handler, which copies only the eight
known top-level fields into a fixed struct and builds no tree, made it about
2.1× faster than the DOM version and about 1.35× faster than the old
scanner, while staying strict.

Fuzzing (`engine/fuzz/fuzz_protocol.cpp`, run under UBSan locally and
ASan+UBSan on Linux) showed the old scanner accepted:

- prices that round to 0 ticks, such as `"price":1e-3`
- a symbol starting with a NUL byte, which became an empty symbol
- concatenated or non-JSON input

The fuzzer now runs every input through both the SAX parser and a DOM-based
reference parser (`engine/fuzz/ParseDom.h`) and fails on any difference in
accept/reject or in any field. To check that this oracle has teeth, a
planted "first duplicate key wins" bug in the SAX parser was caught
immediately.

## 3. End to end, single thread: `replay`

`replay` runs the real parse → `Engine` (book + event generation) →
serialize path on stdin/stdout. The corpus is 529,741 orders, which produce
751,737 events (221,996 fills).

```sh
python engine/bench/make_corpus.py /tmp/c_replay.jsonl     # 8 symbols x 20000 ticks, seed 11
time ./engine/build/replay < /tmp/c_replay.jsonl > /dev/null
# before: the bf1245c engine sources, built the same way
for f in Protocol.h OrderBook.h MemoryPool.h Engine.h replay.cpp SPSCQueue.h; do git show bf1245c:engine/$f > /tmp/old/$f; done
c++ -std=c++17 -O3 -DNDEBUG -I /tmp/old /tmp/old/replay.cpp -o /tmp/replay_old
time /tmp/replay_old < /tmp/c_replay.jsonl > /dev/null
```

| | wall time, 5 runs (s) | median | orders/s |
|---|---|---|---|
| before (`bf1245c`, `-O3`) | 1.86 1.62 1.67 1.77 1.55 | 1.67 s | 317 k |
| **after** | 0.59 0.59 0.58 0.59 0.59 | **0.59 s** | **898 k** |

That is about **2.8×**. Most of the end-to-end gain comes from I/O, not the
book. Profiling the old replay with macOS `sample` showed it dominated by
iostream character-at-a-time `getline`, stdio locking and small `write`
calls, with the parser and book a small share. The replay tool now uses
POSIX `getline` with a 1 MiB output buffer. Its output is byte-identical to
before apart from the new `seq` field, and the differential test against the
Python reference engine checks every event, including `seq`.

## 4. Networked engine through Redis Streams: `bench_streams.py`

Added in Phase 5. This runs the real `engine` binary (ingest thread →
matching thread → publisher thread) against a throwaway local
`redis-server` 8.8.0 on the same machine. It preloads the 529,741-order
replay corpus into `orders`, starts the engine, and times until every
entry is delivered and acknowledged. Acknowledgement happens only after
the order's events are XADDed, so this includes writing all 751,737 events
to `trades`/`order_events`. It then restarts the engine and times the
startup rebuild, a silent replay of the acknowledged stream. Polling uses a
20 ms granularity, and the times include process start.

```sh
python engine/bench/make_corpus.py /tmp/c_replay.jsonl
python engine/bench/bench_streams.py /tmp/c_replay.jsonl 3
```

| run | consume + publish + ack | orders/s | events/s | restart rebuild | rebuild orders/s |
|---|---|---|---|---|---|
| 0 | 1.43 s | 371 k | 527 k | 0.60 s | 884 k |
| 1 | 1.38 s | 383 k | 543 k | 0.60 s | 883 k |
| 2 | 1.35 s | 393 k | 558 k | 0.59 s | 901 k |

Redis runs on the same 10-core machine, so the two processes compete for
CPU and memory bandwidth, and this is a burst over a preloaded backlog, not
a sustained rate. There is no earlier networked baseline (the pre-Phase-5
engine used pub/sub and was never measured), so this table has no "before"
column. In the local e2e run the generator produces about 160 orders/s, far
below these limits.

## 5. ml_service inference: micro-batching, `bench_inference.py`

Added in Phase 6. ml_service scores each polled stream batch at once.
Features are still extracted one event at a time, in `seq` order, because
they are stateful. All trades of the batch then go through one forward pass
(chunks of at most `INFER_MAX_BATCH`, default 256). This benchmark times
`Scorer.mse_batch` (robust scaling, autoencoder forward pass and MSE) on
real feature vectors at different batch sizes, plus the full
`Scorer.score_batch` path. torch 2.15.0 on CPU, Python 3.12.13, same
machine as above.

```sh
cd ml_service && python bench_inference.py              # torch default: 4 intra-op threads
cd ml_service && python bench_inference.py --threads 1
```

Forward pass only, default threads:

| batch | p50 latency / batch | p99 latency / batch | p50 per trade | trades/s |
|---|---|---|---|---|
| 1 | 0.027 ms | 0.034 ms | 26.9 µs | 36,133 |
| 8 | 0.028 ms | 0.033 ms | 3.5 µs | 282,220 |
| 32 | 0.037 ms | 0.044 ms | 1.1 µs | 863,820 |
| 128 | 0.049 ms | 0.054 ms | 0.4 µs | 2,558,109 |
| 256 | 0.059 ms | 0.064 ms | 0.2 µs | 4,292,656 |
| 512 | 0.079 ms | 0.380 ms | 0.2 µs | 5,145,618 |

With `--threads 1` the results were within run-to-run noise (batch 256:
0.060 ms p50, 4.24M trades/s), so this small model gains nothing from
intra-op threads.

The forward pass is dominated by fixed per-call overhead: one trade costs
27 µs, while a batch of 256 costs 59 µs. Batching therefore cuts model
cost per trade by more than 100×. **End to end, the gain is much smaller**,
because per-event feature extraction (pure Python) costs about 88 µs per
trade, counting the order events processed alongside:

| end-to-end `score_batch` (56,426 events, 16,750 trades) | wall time (best of 3) | trades/s |
|---|---|---|
| `max_batch=1` (old per-trade path) | 1.96 s | 8,541 |
| `max_batch=256` | 1.48 s | 11,295 |

That is 1.32× end to end. Feature extraction is now the bottleneck of
ml_service, at about 11k trades/s on one core. That is about 100× the
live demo's trade rate, but it would be the next thing to optimize. The
live histogram `ml_inference_seconds` (per forward pass) and
`ml_inference_batch_size` show what happens in production. At the demo's
rate most batches hold only a few trades, so latency stays near the
batch-1 figure and no time is spent waiting to fill a batch.

## What is *not* measured here

- **Linux numbers.** Everything above is macOS on Apple Silicon. The
  sanitizer runs below used a Linux container, but no timings were taken
  there.

## Sanitizers

| check | where | command | result |
|---|---|---|---|
| UBSan: unit tests + 8M fuzz inputs | macOS (local) | `-DFINSTREAM_SANITIZE=undefined` | clean |
| ASan + UBSan: unit tests, SPSC stress, 3M fuzz inputs | Linux container `gcc:13-bookworm` (GCC 13.5, aarch64) | `cmake -DFINSTREAM_SANITIZE=address,undefined`, then run `test_orderbook`, `test_spsc_stress 500000`, `fuzz_protocol 1000000 {1,2,3}` | clean |
| TSan: SPSC queue stress, 2M items | same container, `--security-opt seccomp=unconfined` (TSan needs `personality()`) | `cmake -DFINSTREAM_SANITIZE=thread`, then `test_spsc_stress 2000000` | clean; also verified to **catch** a planted race (weakening the producer's release store to relaxed produced `data race ... SPSCQueue.h:26`, exit 66) |

Running ASan and TSan **natively on this Mac does not work**: with Apple
clang 17 on macOS 26.5, ASan hangs during runtime initialization and TSan
segfaults, even on a trivial `int main(){}`. That is why those two run in a
Linux container. UBSan works natively.

Linux container command used:

```sh
docker run --rm --security-opt seccomp=unconfined -v "$PWD/engine":/src:ro gcc:13-bookworm bash -c '
  apt-get update -qq && apt-get install -y -qq cmake
  cmake -S /src -B /b-asan -DCMAKE_BUILD_TYPE=RelWithDebInfo -DFINSTREAM_SANITIZE=address,undefined
  cmake --build /b-asan -j --target test_orderbook test_spsc_stress fuzz_protocol
  /b-asan/test_orderbook && /b-asan/test_spsc_stress 500000 && /b-asan/fuzz_protocol 1000000 1
  cmake -S /src -B /b-tsan -DCMAKE_BUILD_TYPE=RelWithDebInfo -DFINSTREAM_SANITIZE=thread
  cmake --build /b-tsan -j --target test_spsc_stress
  TSAN_OPTIONS=halt_on_error=1 /b-tsan/test_spsc_stress 2000000'
```
