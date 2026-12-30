# Shared, consistent min-max caching for time-series dashboards (InfluxDB + Redis)

Code, scripts and raw results for the SEG2102 research article *A Shared Redis Cache for Fast and Up-to-Date Sensor Dashboards on InfluxDB*.

The work reproduces **MinMaxCache** (S. Maroulis et al., "Visualization-Aware Time Series Min-Max Caching
with Error Bound Guarantees," *PVLDB* 17(8):2091-2103, 2024, doi:10.14778/3659437.3659460) on InfluxDB and extends
it with a one-condition fix to the baseline's raw-fetch rule and a shared second-level cache in Redis:

- **Gap fix:** upstream decides between raw points and aggregates from the size of the largest gap in the cache. With
  fragmented coverage it fetches raw data for wide views. The fix decides from the size of the view.
- **Sharing and persistence:** spans built by one dashboard user are reused by every other user and survive restarts.
- **Consistency:** an epoch-stamped invalidation log. Atomic Lua scripts refuse stale write-backs and drop cached
  spans that overlap late-arriving data.
- **Integrity:** every entry carries a CRC32 checksum. Corrupt entries are rejected and removed.
- **Access control:** Redis ACL roles `mmc_rw` (cache clients) and `mmc_ro` (viewers). The default user is locked.

The upstream MinMaxCache repository (https://github.com/athenarc/MinMaxCache) has no license, so this repository
does **not** contain its code. `tools/setup_baseline.sh` clones it and applies our patches.

## Layout

| Path | Content |
|---|---|
| `extension/src/main/java/seg2102/sharedcache/` | `SecondLevelCache` interface, `RedisSpanStore` (Redis tier and Lua scripts), `SpanCodec` (binary format + CRC32) |
| `extension/src/main/java/seg2102/bench/` | `SharedCacheBench` (multi-user benchmark), `SecurityChecks` (integrity, consistency, ACL tests) |
| `patches/0001-m4-attach-results.patch` | One-line fix to the upstream M4 runner (NullPointerException) |
| `patches/0002-shared-l2-hooks.patch` | Hooks in the upstream cache manager that call the L2 tier, span restore/export helpers, the gap fix (`-Dmmc.gapRawFix`, set by the benchmark's `gapFix` argument) and a prefetch counter |
| `tools/` | Baseline setup, synthetic data generator, Redis ACL setup, quiet logging config, Crossref reference checker |
| `experiments/run_all.sh` | The full experiment suite (E1-E6) |
| `notebooks/reproduce_results.ipynb` | Recomputes Tables IV to VIII and Figs. 2 to 5 from the raw CSVs and checks them against `summary.json`. Needs no database |
| `experiments/analyze.py` | Aggregates `results/final` into `summary.json` and draws the paper figures |
| `results/final/` | Raw per-query CSVs and summaries from the runs reported in the paper |
| `results/security/checks.csv` | Output of the security and integrity test matrix |
| `results/equivalence/` | Single-user check: the shared design returns the same result hashes and fetches the same number of points as the per-user cache on 300 queries |
| `paper/figures/` | Figures used in the paper |

## Checking the results without a database

`pip install notebook pandas scipy matplotlib`, open `notebooks/reproduce_results.ipynb` and choose **Run All**. It reads the
raw CSVs in `results/`. It does not rerun the experiments; the steps below do.

## Reproducing

Tested on Windows 11 with Git Bash, OpenJDK 17, Maven 3.9, Python 3.12, InfluxDB OSS 2.7.12 and Memurai 4.1.2
(Redis 7.2 API). On Linux, use Redis 7.2 and set `REDIS_CLI=redis-cli`.

1. Start InfluxDB and run its one-time setup (org `seg2102`, bucket `more`). Start Redis on 127.0.0.1:6379.
2. Create `local.env` (never commit it):
   ```
   INFLUX_URL=http://127.0.0.1:8086
   INFLUX_ORG=seg2102
   INFLUX_BUCKET=more
   INFLUX_TOKEN=<your token>
   ```
3. `bash tools/setup_redis_acl.sh`: generates the Redis passwords into `local.env` and creates the ACL users.
   Run it again after every Redis restart, because ACLs are not persisted.
4. `bash tools/setup_baseline.sh`: clones MinMaxCache at commit 4d88ace, applies the patches and builds
   `bin/baseline-4d88ace-m4fix.jar` (upstream plus the M4 fix, used for E1) and `bin/extension.jar` (plus the L2 tier).
5. Load data: `python -I tools/gen_synthetic.py 1000000 synthetic1m`, and likewise for `4000000 synthetic4m`,
   `16000000 synthetic16m`, `64000000 synthetic64m` and `4000000 upd4m` (seeded random walks, 5 fields, 1-year span).
6. Run `bash experiments/run_all.sh` (all experiments, about 45 minutes on our machine) or `bash experiments/run_all.sh E2`
   (one experiment). Results go to `results/final/`.
7. Run the security checks: `java -cp bin/extension.jar seg2102.bench.SecurityChecks`.
8. Draw the figures: `python -I experiments/analyze.py`.

Why commit 4d88ace: the March 2025 upstream refactor (0bba64f) removed the M4 and raw-cache runners and the data
loader, so later commits can only run MinMaxCache.

## Experiments

| ID | Question | Setup |
|---|---|---|
| E1 | Does the baseline reproduce? | Authors' runner; MinMaxCache vs M4 vs raw cache; 1M-64M points; 5 runs |
| E2 | Does sharing help concurrent users? | 1-16 users, 16M points; original, original + gap fix, shared; 5 repetitions |
| E3 | Does persistence help after a restart? | One session builds the cache; a new session queries |
| E4 | How does it scale with data size? | 8 users, 1M-64M points, same three arms, 5 repetitions |
| E5 | Is sharing safe under late-arriving data? | 4 users, 25 spike updates; no invalidation / full flush / interval invalidation |
| E6 | Which part contributes what? | Ablation: no gap fix, private L2 per user, read-only viewers |

Headline results (means over repetitions; full numbers in `results/final/summary.json` and Section IV of the paper):

| Finding | Result |
|---|---|
| E1 reproduction | MinMaxCache 1.2x (1M) to 3.9x (64M) faster than M4, matching the original ranking |
| Gap fix alone, 16 users on 16M points | 73% fewer InfluxDB points per query, 41% lower mean latency than the original cache |
| E2, sharing on top of the gap fix, 16 users | A further 69% fewer InfluxDB points (p < 0.001); mean latency not significantly changed |
| E3, new session after restart | First view 6.4x faster than the original cache (p < 0.001) |
| E4, 64M points, 8 users | Mean latency 71 ms original, 39 ms with the gap fix, 28 ms shared |
| E5, late-arriving data | Stale answers: original 43%, interval invalidation 0%; 52% fewer DB points than a full flush |
| E6, read-only viewers on a prewarmed cache | 69% fewer DB points and 28% lower mean latency than the gap-fixed cache |
| Security matrix | 42/42 integrity, consistency and ACL checks passed |

"InfluxDB points" include points fetched by prefetching. Latency includes prefetching, which the released baseline runs
before it returns the answer.

## Notes

- All measured runs use `tools/log4j2-quiet.xml`, because upstream logging of every query distorts latency.
- Single-machine setup: InfluxDB, Redis and clients share one host, so there is no network latency. The paper
  discusses this limitation.
- Jars in `bin/` are not committed: they are built locally and contain the local InfluxDB configuration.
