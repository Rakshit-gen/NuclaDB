# Expensive-search capacity sweep

The sweep ran one NuclaDB server on arm64 macOS with Go 1.26.11. Each run seeded 23,000 deterministic vectors across three tenants. Two heavy tenants shared 40 broad-filter hybrid workers using a common text term, `ef_search=1024`, and `top_k=80`. Two workers performed upserts and deletes. A light tenant issued filtered `ef_search=64`, `top_k=10` requests on a 50 requests/s schedule.

The criteria were light-tenant p99 at or below 15 ms and a provisional floor of 125 heavy completions/s. Each setting ran for eight seconds twice with the setting order reversed for the second pass. The heavy rate counts successful requests that finished inside the measurement window. Latency percentiles include successful requests that started inside the window and finished during drain.

| Go CPU slots | Expensive-search limit | Light p99 range | Heavy completions/s range | Both targets |
|---:|---:|---:|---:|:---:|
| 2 | 1 | 13.8–15.4 ms | 107.0–107.9 | No |
| 2 | 2 | 105.5–115.3 ms | 189.8–196.0 | No |
| 3 | 1 | 5.5–7.0 ms | 111.5–112.0 | No |
| 3 | 2 | 9.9–15.4 ms | 228.2–235.2 | No |
| 3 | 3 | 38.5–40.5 ms | 279.5–292.5 | No |
| 4 | 2 | 7.6–9.8 ms | 231.1–233.4 | Yes |
| 4 | 3 | 13.5–19.1 ms | 263.4–272.8 | No |

## Confirmation on the final build

The checked-in driver repeated both candidate settings on a fresh data directory for each run.

| Go CPU slots | Expensive-search limit | Light p99 range | Heavy completions/s range | Both targets |
|---:|---:|---:|---:|:---:|
| 3 | 2 | 12.6–13.6 ms | 224.2–238.0 | Yes |
| 4 | 2 | 11.8–13.7 ms | 227.1–227.5 | Yes |

All four confirmation runs completed 400 light requests each and returned zero request errors.

Use `GOMAXPROCS=4` with `-expensive-search-limit=2` for this workload. It met both targets in both confirmation runs. Three CPU slots with limit two exceeded the light p99 target in the sweep. Neither tested two-CPU setting met both targets. Set the flag to 0 to use half of configured Go CPU parallelism, with a minimum of one.

A later pair of 45-second runs at 4:2 completed 2,250 light queries each
without errors. Heavy queries completed at 236.7/s and 189.3/s. Light
p99 was 6.5 ms and 17.8 ms. The second run overlapped local Go verification,
so the pair does not establish repeatable isolation at the 15 ms target
under host contention.

## v0.5.4 sustained run

Two 60-second runs per setting used four Go CPU slots.
Light latency was measured from the scheduled arrival, including time
spent waiting for the probe worker. Older rows time from dispatch.

| Expensive slots | Run | Light p99 | Light completions | Heavy completions/s | Heavy errors | Peak server RSS |
|---:|---:|---:|---:|---:|---:|---:|
| 2 | 1 | 16.55 ms | 3,000 | 365.4 | 0 | 83.9 MiB |
| 2 | 2 | 9.48 ms | 3,000 | 396.3 | 0 | 83.8 MiB |
| 1 | 1 | 19.92 ms | 3,000 | 105.8 | 0 | 80.6 MiB |
| 1 | 2 | 102.33 ms | 3,000 | 89.3 | 81 HTTP 429 | 78.7 MiB |

Two slots exceeded the provisional 125 heavy completions/s floor in both
runs, while one run missed the 15 ms light p99 target. One slot missed
both targets in both runs. Keep two slots as the starting point for this
workload and measure isolation under the intended host load.

## Reproduction

```sh
go build -o /tmp/nucladbd ./cmd/nucladbd
python3 bench/search_capacity.py /tmp/nucladbd > search-capacity.jsonl
```

For the candidate confirmation, add `--settings 3:2 4:2 --repeats 2`. The results cover one host and this specific workload. For the sustained run,
use `--settings 4:2 --seconds 60 --repeats 2`, then repeat with `4:1`.
