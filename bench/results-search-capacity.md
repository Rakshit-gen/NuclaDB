# Expensive-search capacity sweep

The sweep ran one NuclaDB server on arm64 macOS with Go 1.26.11. Each run seeded 23,000 deterministic vectors across three tenants. Two heavy tenants shared 40 broad-filter hybrid workers using a common text term, `ef_search=1024`, and `top_k=80`. Two workers performed upserts and deletes. A light tenant issued filtered `ef_search=64`, `top_k=10` requests on a 50 requests/s schedule.

The criteria were light-tenant p99 at or below 15 ms and a provisional floor of 125 heavy completions/s. Each setting ran for eight seconds twice with the setting order reversed for the second pass. The heavy rate is successful requests started in the eight-second window, including completions during drain, divided by eight. Up to 40 heavy requests can be in flight at the cutoff, so the qualifying settings have more than enough margin over the floor.

| Go CPU slots | Expensive-search limit | Light p99 range | Heavy completions/s range | Both targets |
|---:|---:|---:|---:|:---:|
| 2 | 1 | 14.0–14.0 ms | 111.0–112.5 | No |
| 2 | 2 | 94.0–97.5 ms | 193.0–193.1 | No |
| 3 | 1 | 7.3–7.8 ms | 116.2–118.4 | No |
| 3 | 2 | 9.3–12.0 ms | 228.8–237.5 | Yes |
| 3 | 3 | 42.7–44.0 ms | 273.6–288.8 | No |
| 4 | 2 | 7.3–9.1 ms | 231.8–254.5 | Yes |
| 4 | 3 | 15.4–16.9 ms | 279.9–288.9 | No |

## Confirmation on the final build

The checked-in driver repeated both candidate settings on a fresh data directory for each run.

| Go CPU slots | Expensive-search limit | Light p99 range | Heavy completions/s range | Both targets |
|---:|---:|---:|---:|:---:|
| 3 | 2 | 12.3–20.4 ms | 213.5–234.0 | No |
| 4 | 2 | 9.1–9.4 ms | 223.6–227.9 | Yes |

All four confirmation runs completed 400 light requests each and returned zero request errors.

Use `GOMAXPROCS=4` with `-expensive-search-limit=2` for this workload. It met both targets in both confirmation runs. Three CPU slots with limit two passed the sweep and missed the light p99 target in one confirmation run. Neither tested two-CPU setting met both targets. Set the flag to 0 to use half of configured Go CPU parallelism, with a minimum of one.

## Reproduction

```sh
go build -o /tmp/nucladbd ./cmd/nucladbd
python3 bench/search_capacity.py /tmp/nucladbd > search-capacity.jsonl
```

For the candidate confirmation, add `--settings 3:2 4:2 --repeats 2`. The results cover one host and this specific workload.
