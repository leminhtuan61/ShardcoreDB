# Memory rand-slab-churn + rand-log-churn + rand-slab-static + rand-log-static + rand-slab-pipeline + rand-log-pipeline

Up to 2 repeat(s) per cell, each in a fresh server; keys are 16B; loaded over 100 connections, every key written once. Values are the median over repeats; spread = half-range as ±%, with the full (max-min)/mean in parentheses.

Value content: random (`random` = random bytes, `repeat` = one repeated byte). Baseline for relative cost: `overkilldb` (recorded with the results).

- payload = key bytes + value bytes of every key stored.
- memory (RSS) = RSS after the load - RSS of the empty server; memory (used_memory) = the same from the server's own `INFO` figure.
- bytes/key = memory / keys; overhead B/key = bytes/key (RSS) - payload per key; ratio = bytes/key (RSS) / payload per key.
- efficiency = payload / memory: the share of the server's memory that is the user's data. Above 100% the server stores the values in less than their size.
- overhead % = (memory - payload) / payload.
- vs `overkilldb` = memory (RSS) / memory (RSS) of `overkilldb` in the same cell - 1.
- MB = 2^20 bytes.

Cells without a result (skipped = the docker host did not have the memory free; failed = the cell stopped with an error):

- static/k4000000-v1024-ttl/dragonfly/rep1: skipped, available=6932MB estimated_need=5538MB headroom=2048MB
- static/k4000000-v1024-ttl/dragonfly/rep2: skipped, available=6935MB estimated_need=5538MB headroom=2048MB
- static/k4000000-v1024-ttl/overkilldb/rep1: skipped, available=6932MB estimated_need=5538MB headroom=2048MB
- static/k4000000-v1024-ttl/overkilldb/rep2: skipped, available=6932MB estimated_need=5538MB headroom=2048MB
- static/k4000000-v1024-ttl/overkilldb-slab/rep1: skipped, available=6928MB estimated_need=5538MB headroom=2048MB
- static/k4000000-v1024-ttl/overkilldb-slab/rep2: skipped, available=6938MB estimated_need=5538MB headroom=2048MB
- static/k4000000-v1024-ttl/valkey/rep1: skipped, available=6930MB estimated_need=5538MB headroom=2048MB
- static/k4000000-v1024-ttl/valkey/rep2: skipped, available=6938MB estimated_need=5538MB headroom=2048MB

## memory: efficiency (payload / memory by RSS)

| keys | value B | content | TTL | dragonfly | overkilldb | overkilldb-slab | valkey |
|---|---|---|---|---|---|---|---|
| 1,000,000 | 8 | random | yes | 24.0% | 38.2% | 38.3% | 26.1% |
| 1,000,000 | 32 | random | yes | 36.4% | 54.9% | 55.1% | 38.8% |
| 1,000,000 | 32 | random | no | 48.0% | 60.8% | 60.8% | 57.5% |
| 1,000,000 | 64 | random | yes | 48.7% | 67.2% | 67.3% | 51.4% |
| 1,000,000 | 128 | random | yes | 63.0% | 78.6% | 78.6% | 57.1% |
| 1,000,000 | 256 | random | yes | 76.1% | 87.2% | 79.2% | 65.9% |
| 1,000,000 | 1024 | random | yes | 92.4% | 96.1% | 79.7% | 75.6% |
| 1,000,000 | mixed | random | yes | 59.2% | 76.3% | 70.8% | 61.2% |
| 1,000,000 | mixed | random | no | 69.4% | 80.2% | 72.6% | 71.3% |
| 4,000,000 | 8 | random | yes | 24.1% | 43.0% | 43.0% | 26.1% |
| 4,000,000 | 32 | random | yes | 36.5% | 60.0% | 60.0% | 38.8% |
| 4,000,000 | 32 | random | no | 48.3% | 66.9% | 66.9% | 58.0% |
| 4,000,000 | 64 | random | yes | 48.9% | 71.5% | 71.6% | 51.3% |
| 4,000,000 | 128 | random | yes | 63.2% | 81.9% | 81.9% | 57.0% |
| 4,000,000 | 256 | random | yes | 76.2% | 89.4% | 80.9% | 65.9% |
| 4,000,000 | mixed | random | yes | 59.4% | 80.0% | 74.0% | 61.2% |
| 4,000,000 | mixed | random | no | 69.7% | 84.2% | 75.8% | 71.7% |

## memory: cost relative to overkilldb (memory by RSS)

| keys | value B | content | TTL | dragonfly | overkilldb-slab | valkey |
|---|---|---|---|---|---|---|
| 1,000,000 | 8 | random | yes | +59.1% | -0.2% | +46.7% |
| 1,000,000 | 32 | random | yes | +51.1% | -0.4% | +41.6% |
| 1,000,000 | 32 | random | no | +26.7% | +0.0% | +5.7% |
| 1,000,000 | 64 | random | yes | +37.9% | -0.2% | +30.8% |
| 1,000,000 | 128 | random | yes | +24.7% | -0.1% | +37.6% |
| 1,000,000 | 256 | random | yes | +14.6% | +10.2% | +32.4% |
| 1,000,000 | 1024 | random | yes | +4.0% | +20.6% | +27.2% |
| 1,000,000 | mixed | random | yes | +29.0% | +7.8% | +24.8% |
| 1,000,000 | mixed | random | no | +15.4% | +10.5% | +12.4% |
| 4,000,000 | 8 | random | yes | +78.2% | -0.1% | +64.5% |
| 4,000,000 | 32 | random | yes | +64.4% | -0.1% | +54.8% |
| 4,000,000 | 32 | random | no | +38.6% | +0.0% | +15.3% |
| 4,000,000 | 64 | random | yes | +46.4% | -0.1% | +39.4% |
| 4,000,000 | 128 | random | yes | +29.6% | +0.0% | +43.5% |
| 4,000,000 | 256 | random | yes | +17.4% | +10.5% | +35.8% |
| 4,000,000 | mixed | random | yes | +34.8% | +8.1% | +30.7% |
| 4,000,000 | mixed | random | no | +20.8% | +11.0% | +17.4% |

## memory: bytes per key (RSS)

| keys | value B | content | TTL | dragonfly | overkilldb | overkilldb-slab | valkey |
|---|---|---|---|---|---|---|---|
| 1,000,000 | 8 | random | yes | 100 | 63 | 63 | 92 |
| 1,000,000 | 32 | random | yes | 132 | 87 | 87 | 124 |
| 1,000,000 | 32 | random | no | 100 | 79 | 79 | 83 |
| 1,000,000 | 64 | random | yes | 164 | 119 | 119 | 156 |
| 1,000,000 | 128 | random | yes | 229 | 183 | 183 | 252 |
| 1,000,000 | 256 | random | yes | 357 | 312 | 343 | 413 |
| 1,000,000 | 1024 | random | yes | 1,126 | 1,082 | 1,306 | 1,376 |
| 1,000,000 | mixed | random | yes | 217 | 168 | 181 | 210 |
| 1,000,000 | mixed | random | no | 185 | 160 | 177 | 180 |
| 4,000,000 | 8 | random | yes | 99 | 56 | 56 | 92 |
| 4,000,000 | 32 | random | yes | 132 | 80 | 80 | 124 |
| 4,000,000 | 32 | random | no | 99 | 72 | 72 | 83 |
| 4,000,000 | 64 | random | yes | 164 | 112 | 112 | 156 |
| 4,000,000 | 128 | random | yes | 228 | 176 | 176 | 252 |
| 4,000,000 | 256 | random | yes | 357 | 304 | 336 | 413 |
| 4,000,000 | mixed | random | yes | 216 | 161 | 174 | 210 |
| 4,000,000 | mixed | random | no | 184 | 153 | 170 | 179 |

## memory: static cells

| keys | value B | content | TTL | target | RSS empty MB | RSS loaded MB | bytes/key (RSS) | spread | bytes/key (used_memory) | payload B/key | overhead B/key | ratio to payload | load ops/s | repeats |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 1,000,000 | 8 | random | yes | dragonfly | 13.9 | 109.2 | 99.9 | ±0.0% (0.0%) | 98.6 | 24.0 | 75.9 | 4.16 | 212,558 | 2 |
| 1,000,000 | 8 | random | yes | overkilldb | 1.8 | 61.6 | 62.8 | ±0.2% (0.4%) | 53.1 | 24.0 | 38.8 | 2.62 | 270,390 | 2 |
| 1,000,000 | 8 | random | yes | overkilldb-slab | 1.8 | 61.5 | 62.6 | ±0.0% (0.0%) | 53.1 | 24.0 | 38.6 | 2.61 | 284,865 | 2 |
| 1,000,000 | 8 | random | yes | valkey | 12.6 | 100.5 | 92.1 | ±0.3% (0.6%) | 92.0 | 24.0 | 68.1 | 3.84 | 133,964 | 2 |
| 1,000,000 | 32 | random | yes | dragonfly | 14.1 | 140.0 | 132.0 | ±0.1% (0.1%) | 130.6 | 48.0 | 84.0 | 2.75 | 205,709 | 2 |
| 1,000,000 | 32 | random | yes | overkilldb | 1.8 | 85.1 | 87.4 | ±0.1% (0.2%) | 76.2 | 48.0 | 39.4 | 1.82 | 275,174 | 2 |
| 1,000,000 | 32 | random | yes | overkilldb-slab | 1.8 | 84.8 | 87.0 | ±0.0% (0.0%) | 76.1 | 48.0 | 39.0 | 1.81 | 295,097 | 2 |
| 1,000,000 | 32 | random | yes | valkey | 12.6 | 130.6 | 123.7 | ±0.0% (0.0%) | 123.9 | 48.0 | 75.7 | 2.58 | 136,743 | 2 |
| 1,000,000 | 32 | random | no | dragonfly | 13.9 | 109.3 | 100.0 | ±0.0% (0.1%) | 98.6 | 48.0 | 52.0 | 2.08 | 195,818 | 2 |
| 1,000,000 | 32 | random | no | overkilldb | 1.8 | 77.0 | 78.9 | ±0.2% (0.3%) | 67.7 | 48.0 | 30.9 | 1.64 | 284,898 | 2 |
| 1,000,000 | 32 | random | no | overkilldb-slab | 1.8 | 77.0 | 78.9 | ±0.2% (0.3%) | 67.8 | 48.0 | 30.9 | 1.64 | 275,322 | 2 |
| 1,000,000 | 32 | random | no | valkey | 12.6 | 92.2 | 83.4 | ±0.0% (0.1%) | 81.5 | 48.0 | 35.4 | 1.74 | 140,722 | 2 |
| 1,000,000 | 64 | random | yes | dragonfly | 14.1 | 170.6 | 164.2 | ±0.0% (0.1%) | 162.6 | 80.0 | 84.2 | 2.05 | 195,955 | 2 |
| 1,000,000 | 64 | random | yes | overkilldb | 1.8 | 115.3 | 119.1 | ±0.1% (0.1%) | 107.6 | 80.0 | 39.1 | 1.49 | 273,369 | 2 |
| 1,000,000 | 64 | random | yes | overkilldb-slab | 1.8 | 115.1 | 118.9 | ±0.1% (0.2%) | 107.6 | 80.0 | 38.9 | 1.49 | 296,970 | 2 |
| 1,000,000 | 64 | random | yes | valkey | 12.6 | 161.1 | 155.7 | ±0.0% (0.0%) | 155.9 | 80.0 | 75.7 | 1.95 | 132,602 | 2 |
| 1,000,000 | 128 | random | yes | dragonfly | 14.1 | 232.0 | 228.5 | ±0.1% (0.1%) | 226.6 | 144.0 | 84.5 | 1.59 | 187,215 | 2 |
| 1,000,000 | 128 | random | yes | overkilldb | 1.8 | 176.5 | 183.2 | ±0.1% (0.1%) | 172.6 | 144.0 | 39.2 | 1.27 | 267,817 | 2 |
| 1,000,000 | 128 | random | yes | overkilldb-slab | 1.8 | 176.4 | 183.1 | ±0.0% (0.0%) | 172.6 | 144.0 | 39.1 | 1.27 | 290,837 | 2 |
| 1,000,000 | 128 | random | yes | valkey | 12.6 | 253.2 | 252.2 | ±0.1% (0.1%) | 251.9 | 144.0 | 108.2 | 1.75 | 108,338 | 2 |
| 1,000,000 | 256 | random | yes | dragonfly | 14.0 | 354.9 | 357.4 | ±0.0% (0.0%) | 354.6 | 272.0 | 85.4 | 1.31 | 186,244 | 2 |
| 1,000,000 | 256 | random | yes | overkilldb | 1.8 | 299.1 | 311.8 | ±0.0% (0.1%) | 300.6 | 272.0 | 39.8 | 1.15 | 232,790 | 2 |
| 1,000,000 | 256 | random | yes | overkilldb-slab | 1.8 | 329.3 | 343.5 | ±0.0% (0.0%) | 332.0 | 272.0 | 71.5 | 1.26 | 263,494 | 2 |
| 1,000,000 | 256 | random | yes | valkey | 12.6 | 406.4 | 412.9 | ±0.1% (0.1%) | 411.9 | 272.0 | 140.9 | 1.52 | 128,141 | 2 |
| 1,000,000 | 1024 | random | yes | dragonfly | 14.1 | 1,087.8 | 1,125.9 | ±0.0% (0.0%) | 1,122.6 | 1,040.0 | 85.9 | 1.08 | 167,169 | 2 |
| 1,000,000 | 1024 | random | yes | overkilldb | 1.8 | 1,033.9 | 1,082.3 | ±0.0% (0.0%) | 1,069.2 | 1,040.0 | 42.3 | 1.04 | 210,416 | 2 |
| 1,000,000 | 1024 | random | yes | overkilldb-slab | 1.8 | 1,246.9 | 1,305.7 | ±0.0% (0.0%) | 1,292.6 | 1,040.0 | 265.7 | 1.26 | 184,053 | 2 |
| 1,000,000 | 1024 | random | yes | valkey | 12.6 | 1,325.3 | 1,376.4 | ±0.0% (0.0%) | 1,372.0 | 1,040.0 | 336.4 | 1.32 | 109,519 | 2 |
| 1,000,000 | mixed | random | yes | dragonfly | 14.0 | 221.2 | 217.2 | ±0.0% (0.0%) | 214.6 | 128.5 | 88.7 | 1.69 | 207,801 | 2 |
| 1,000,000 | mixed | random | yes | overkilldb | 1.8 | 162.3 | 168.4 | ±0.2% (0.4%) | 155.8 | 128.5 | 39.9 | 1.31 | 256,931 | 2 |
| 1,000,000 | mixed | random | yes | overkilldb-slab | 1.8 | 174.8 | 181.5 | ±0.1% (0.2%) | 180.0 | 128.5 | 53.0 | 1.41 | 288,538 | 2 |
| 1,000,000 | mixed | random | yes | valkey | 12.6 | 213.0 | 210.1 | ±0.0% (0.0%) | 210.4 | 128.5 | 81.6 | 1.64 | 128,226 | 2 |
| 1,000,000 | mixed | random | no | dragonfly | 14.0 | 190.5 | 185.1 | ±0.0% (0.0%) | 182.6 | 128.5 | 56.6 | 1.44 | 208,856 | 2 |
| 1,000,000 | mixed | random | no | overkilldb | 1.8 | 154.6 | 160.3 | ±0.0% (0.0%) | 149.6 | 128.5 | 31.8 | 1.25 | 257,762 | 2 |
| 1,000,000 | mixed | random | no | overkilldb-slab | 1.8 | 170.6 | 177.1 | ±0.0% (0.0%) | 174.7 | 128.5 | 48.6 | 1.38 | 305,266 | 2 |
| 1,000,000 | mixed | random | no | valkey | 12.6 | 184.5 | 180.2 | ±0.0% (0.0%) | 175.5 | 128.5 | 51.7 | 1.40 | 138,002 | 2 |
| 4,000,000 | 8 | random | yes | dragonfly | 14.1 | 393.5 | 99.5 | ±0.0% (0.0%) | 99.0 | 24.0 | 75.5 | 4.14 | 205,146 | 2 |
| 4,000,000 | 8 | random | yes | overkilldb | 1.8 | 214.7 | 55.8 | ±0.0% (0.1%) | 51.5 | 24.0 | 31.8 | 2.33 | 264,423 | 2 |
| 4,000,000 | 8 | random | yes | overkilldb-slab | 1.8 | 214.5 | 55.8 | ±0.1% (0.2%) | 51.5 | 24.0 | 31.8 | 2.32 | 295,058 | 2 |
| 4,000,000 | 8 | random | yes | valkey | 12.6 | 363.0 | 91.8 | ±0.0% (0.0%) | 92.2 | 24.0 | 67.8 | 3.83 | 139,606 | 2 |
| 4,000,000 | 32 | random | yes | dragonfly | 14.1 | 516.0 | 131.6 | ±0.0% (0.0%) | 131.0 | 48.0 | 83.6 | 2.74 | 198,905 | 2 |
| 4,000,000 | 32 | random | yes | overkilldb | 1.8 | 307.1 | 80.0 | ±0.1% (0.1%) | 75.3 | 48.0 | 32.0 | 1.67 | 263,795 | 2 |
| 4,000,000 | 32 | random | yes | overkilldb-slab | 1.8 | 306.9 | 80.0 | ±0.0% (0.1%) | 75.3 | 48.0 | 32.0 | 1.67 | 278,441 | 2 |
| 4,000,000 | 32 | random | yes | valkey | 12.6 | 485.1 | 123.9 | ±0.0% (0.1%) | 124.2 | 48.0 | 75.9 | 2.58 | 138,548 | 2 |
| 4,000,000 | 32 | random | no | dragonfly | 14.0 | 393.4 | 99.5 | ±0.0% (0.1%) | 99.0 | 48.0 | 51.5 | 2.07 | 201,218 | 2 |
| 4,000,000 | 32 | random | no | overkilldb | 1.8 | 275.5 | 71.8 | ±0.0% (0.1%) | 67.2 | 48.0 | 23.8 | 1.50 | 270,119 | 2 |
| 4,000,000 | 32 | random | no | overkilldb-slab | 1.8 | 275.6 | 71.8 | ±0.0% (0.1%) | 67.2 | 48.0 | 23.8 | 1.50 | 268,625 | 2 |
| 4,000,000 | 32 | random | no | valkey | 12.6 | 328.3 | 82.7 | ±0.0% (0.0%) | 81.5 | 48.0 | 34.7 | 1.72 | 132,479 | 2 |
| 4,000,000 | 64 | random | yes | dragonfly | 14.0 | 638.6 | 163.8 | ±0.0% (0.0%) | 163.0 | 80.0 | 83.8 | 2.05 | 203,328 | 2 |
| 4,000,000 | 64 | random | yes | overkilldb | 1.8 | 428.4 | 111.8 | ±0.1% (0.1%) | 107.6 | 80.0 | 31.8 | 1.40 | 263,862 | 2 |
| 4,000,000 | 64 | random | yes | overkilldb-slab | 1.8 | 428.1 | 111.8 | ±0.0% (0.1%) | 107.6 | 80.0 | 31.8 | 1.40 | 274,323 | 2 |
| 4,000,000 | 64 | random | yes | valkey | 12.6 | 607.4 | 155.9 | ±0.0% (0.0%) | 156.2 | 80.0 | 75.9 | 1.95 | 137,422 | 2 |
| 4,000,000 | 128 | random | yes | dragonfly | 14.0 | 883.6 | 227.9 | ±0.0% (0.0%) | 227.0 | 144.0 | 83.9 | 1.58 | 195,395 | 2 |
| 4,000,000 | 128 | random | yes | overkilldb | 1.8 | 672.8 | 175.9 | ±0.0% (0.0%) | 171.6 | 144.0 | 31.9 | 1.22 | 250,711 | 2 |
| 4,000,000 | 128 | random | yes | overkilldb-slab | 1.8 | 672.7 | 175.9 | ±0.0% (0.0%) | 171.6 | 144.0 | 31.9 | 1.22 | 266,480 | 2 |
| 4,000,000 | 128 | random | yes | valkey | 12.6 | 975.5 | 252.4 | ±0.0% (0.0%) | 252.2 | 144.0 | 108.4 | 1.75 | 132,232 | 2 |
| 4,000,000 | 256 | random | yes | dragonfly | 14.0 | 1,375.7 | 357.0 | ±0.0% (0.0%) | 355.0 | 272.0 | 85.0 | 1.31 | 159,935 | 2 |
| 4,000,000 | 256 | random | yes | overkilldb | 1.8 | 1,161.9 | 304.1 | ±0.0% (0.0%) | 299.5 | 272.0 | 32.1 | 1.12 | 222,996 | 2 |
| 4,000,000 | 256 | random | yes | overkilldb-slab | 1.8 | 1,283.6 | 336.0 | ±0.0% (0.0%) | 331.5 | 272.0 | 64.0 | 1.24 | 259,115 | 2 |
| 4,000,000 | 256 | random | yes | valkey | 12.6 | 1,587.8 | 412.9 | ±0.0% (0.0%) | 412.2 | 272.0 | 140.9 | 1.52 | 119,822 | 2 |
| 4,000,000 | mixed | random | yes | dragonfly | 14.0 | 839.9 | 216.5 | ±0.0% (0.0%) | 215.0 | 128.5 | 88.0 | 1.69 | 169,327 | 2 |
| 4,000,000 | mixed | random | yes | overkilldb | 1.8 | 614.3 | 160.6 | ±0.0% (0.1%) | 155.8 | 128.5 | 32.1 | 1.25 | 247,052 | 2 |
| 4,000,000 | mixed | random | yes | overkilldb-slab | 1.8 | 664.0 | 173.6 | ±0.0% (0.0%) | 170.5 | 128.5 | 45.1 | 1.35 | 248,400 | 2 |
| 4,000,000 | mixed | random | yes | valkey | 12.6 | 813.5 | 210.0 | ±0.0% (0.0%) | 210.6 | 128.5 | 81.5 | 1.63 | 129,323 | 2 |
| 4,000,000 | mixed | random | no | dragonfly | 14.0 | 717.3 | 184.4 | ±0.0% (0.0%) | 183.0 | 128.5 | 55.9 | 1.44 | 198,489 | 2 |
| 4,000,000 | mixed | random | no | overkilldb | 1.8 | 584.1 | 152.7 | ±0.1% (0.1%) | 148.0 | 128.5 | 24.2 | 1.19 | 269,642 | 2 |
| 4,000,000 | mixed | random | no | overkilldb-slab | 1.8 | 648.4 | 169.5 | ±0.0% (0.0%) | 166.3 | 128.5 | 41.0 | 1.32 | 265,334 | 2 |
| 4,000,000 | mixed | random | no | valkey | 12.6 | 696.4 | 179.3 | ±0.0% (0.0%) | 175.5 | 128.5 | 50.8 | 1.40 | 128,288 | 2 |

## memory: static cells, in percent

| keys | value B | content | TTL | target | payload MB | memory MB (RSS) | memory MB (used_memory) | efficiency (RSS) | efficiency (used_memory) | overhead (RSS) | overhead (used_memory) | vs overkilldb (RSS) |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 1,000,000 | 8 | random | yes | dragonfly | 22.9 | 95.3 | 94.0 | 24.0% | 24.3% | 316.3% | 310.8% | +59.1% |
| 1,000,000 | 8 | random | yes | overkilldb | 22.9 | 59.9 | 50.6 | 38.2% | 45.2% | 161.6% | 121.1% | +0.0% |
| 1,000,000 | 8 | random | yes | overkilldb-slab | 22.9 | 59.8 | 50.6 | 38.3% | 45.2% | 161.1% | 121.2% | -0.2% |
| 1,000,000 | 8 | random | yes | valkey | 22.9 | 87.8 | 87.8 | 26.1% | 26.1% | 283.8% | 283.5% | +46.7% |
| 1,000,000 | 32 | random | yes | dragonfly | 45.8 | 125.9 | 124.6 | 36.4% | 36.8% | 175.0% | 172.1% | +51.1% |
| 1,000,000 | 32 | random | yes | overkilldb | 45.8 | 83.3 | 72.6 | 54.9% | 63.0% | 82.0% | 58.6% | +0.0% |
| 1,000,000 | 32 | random | yes | overkilldb-slab | 45.8 | 83.0 | 72.6 | 55.1% | 63.0% | 81.3% | 58.6% | -0.4% |
| 1,000,000 | 32 | random | yes | valkey | 45.8 | 118.0 | 118.2 | 38.8% | 38.7% | 157.7% | 158.2% | +41.6% |
| 1,000,000 | 32 | random | no | dragonfly | 45.8 | 95.4 | 94.0 | 48.0% | 48.7% | 108.3% | 105.4% | +26.7% |
| 1,000,000 | 32 | random | no | overkilldb | 45.8 | 75.2 | 64.6 | 60.8% | 70.9% | 64.4% | 41.1% | +0.0% |
| 1,000,000 | 32 | random | no | overkilldb-slab | 45.8 | 75.2 | 64.6 | 60.8% | 70.8% | 64.4% | 41.1% | +0.0% |
| 1,000,000 | 32 | random | no | valkey | 45.8 | 79.6 | 77.7 | 57.5% | 58.9% | 73.8% | 69.7% | +5.7% |
| 1,000,000 | 64 | random | yes | dragonfly | 76.3 | 156.6 | 155.1 | 48.7% | 49.2% | 105.2% | 103.2% | +37.9% |
| 1,000,000 | 64 | random | yes | overkilldb | 76.3 | 113.6 | 102.6 | 67.2% | 74.3% | 48.9% | 34.5% | +0.0% |
| 1,000,000 | 64 | random | yes | overkilldb-slab | 76.3 | 113.4 | 102.6 | 67.3% | 74.3% | 48.6% | 34.5% | -0.2% |
| 1,000,000 | 64 | random | yes | valkey | 76.3 | 148.5 | 148.7 | 51.4% | 51.3% | 94.7% | 94.9% | +30.8% |
| 1,000,000 | 128 | random | yes | dragonfly | 137.3 | 217.9 | 216.1 | 63.0% | 63.5% | 58.7% | 57.4% | +24.7% |
| 1,000,000 | 128 | random | yes | overkilldb | 137.3 | 174.8 | 164.6 | 78.6% | 83.4% | 27.2% | 19.9% | +0.0% |
| 1,000,000 | 128 | random | yes | overkilldb-slab | 137.3 | 174.6 | 164.6 | 78.6% | 83.4% | 27.2% | 19.9% | -0.1% |
| 1,000,000 | 128 | random | yes | valkey | 137.3 | 240.5 | 240.3 | 57.1% | 57.2% | 75.1% | 74.9% | +37.6% |
| 1,000,000 | 256 | random | yes | dragonfly | 259.4 | 340.9 | 338.2 | 76.1% | 76.7% | 31.4% | 30.4% | +14.6% |
| 1,000,000 | 256 | random | yes | overkilldb | 259.4 | 297.4 | 286.6 | 87.2% | 90.5% | 14.6% | 10.5% | +0.0% |
| 1,000,000 | 256 | random | yes | overkilldb-slab | 259.4 | 327.6 | 316.6 | 79.2% | 81.9% | 26.3% | 22.1% | +10.2% |
| 1,000,000 | 256 | random | yes | valkey | 259.4 | 393.8 | 392.9 | 65.9% | 66.0% | 51.8% | 51.5% | +32.4% |
| 1,000,000 | 1024 | random | yes | dragonfly | 991.8 | 1,073.7 | 1,070.6 | 92.4% | 92.6% | 8.3% | 7.9% | +4.0% |
| 1,000,000 | 1024 | random | yes | overkilldb | 991.8 | 1,032.2 | 1,019.7 | 96.1% | 97.3% | 4.1% | 2.8% | +0.0% |
| 1,000,000 | 1024 | random | yes | overkilldb-slab | 991.8 | 1,245.2 | 1,232.7 | 79.7% | 80.5% | 25.5% | 24.3% | +20.6% |
| 1,000,000 | 1024 | random | yes | valkey | 991.8 | 1,312.6 | 1,308.4 | 75.6% | 75.8% | 32.3% | 31.9% | +27.2% |
| 1,000,000 | mixed | random | yes | dragonfly | 122.5 | 207.2 | 204.7 | 59.2% | 59.9% | 69.0% | 67.0% | +29.0% |
| 1,000,000 | mixed | random | yes | overkilldb | 122.5 | 160.6 | 148.6 | 76.3% | 82.5% | 31.0% | 21.3% | +0.0% |
| 1,000,000 | mixed | random | yes | overkilldb-slab | 122.5 | 173.1 | 171.6 | 70.8% | 71.4% | 41.2% | 40.0% | +7.8% |
| 1,000,000 | mixed | random | yes | valkey | 122.5 | 200.3 | 200.6 | 61.2% | 61.1% | 63.5% | 63.7% | +24.8% |
| 1,000,000 | mixed | random | no | dragonfly | 122.5 | 176.5 | 174.1 | 69.4% | 70.4% | 44.0% | 42.1% | +15.4% |
| 1,000,000 | mixed | random | no | overkilldb | 122.5 | 152.9 | 142.6 | 80.2% | 85.9% | 24.8% | 16.4% | +0.0% |
| 1,000,000 | mixed | random | no | overkilldb-slab | 122.5 | 168.9 | 166.6 | 72.6% | 73.5% | 37.8% | 36.0% | +10.5% |
| 1,000,000 | mixed | random | no | valkey | 122.5 | 171.9 | 167.3 | 71.3% | 73.2% | 40.2% | 36.5% | +12.4% |
| 4,000,000 | 8 | random | yes | dragonfly | 91.6 | 379.5 | 377.6 | 24.1% | 24.2% | 314.5% | 312.5% | +78.2% |
| 4,000,000 | 8 | random | yes | overkilldb | 91.6 | 212.9 | 196.4 | 43.0% | 46.6% | 132.6% | 114.5% | +0.0% |
| 4,000,000 | 8 | random | yes | overkilldb-slab | 91.6 | 212.8 | 196.4 | 43.0% | 46.6% | 132.4% | 114.5% | -0.1% |
| 4,000,000 | 8 | random | yes | valkey | 91.6 | 350.3 | 351.8 | 26.1% | 26.0% | 282.7% | 284.3% | +64.5% |
| 4,000,000 | 32 | random | yes | dragonfly | 183.1 | 502.0 | 499.7 | 36.5% | 36.6% | 174.1% | 172.9% | +64.4% |
| 4,000,000 | 32 | random | yes | overkilldb | 183.1 | 305.3 | 287.4 | 60.0% | 63.7% | 66.7% | 57.0% | +0.0% |
| 4,000,000 | 32 | random | yes | overkilldb-slab | 183.1 | 305.1 | 287.4 | 60.0% | 63.7% | 66.6% | 57.0% | -0.1% |
| 4,000,000 | 32 | random | yes | valkey | 183.1 | 472.5 | 473.9 | 38.8% | 38.6% | 158.0% | 158.8% | +54.8% |
| 4,000,000 | 32 | random | no | dragonfly | 183.1 | 379.4 | 377.6 | 48.3% | 48.5% | 107.2% | 106.2% | +38.6% |
| 4,000,000 | 32 | random | no | overkilldb | 183.1 | 273.8 | 256.4 | 66.9% | 71.4% | 49.5% | 40.0% | +0.0% |
| 4,000,000 | 32 | random | no | overkilldb-slab | 183.1 | 273.9 | 256.4 | 66.9% | 71.4% | 49.6% | 40.0% | +0.0% |
| 4,000,000 | 32 | random | no | valkey | 183.1 | 315.7 | 310.8 | 58.0% | 58.9% | 72.4% | 69.7% | +15.3% |
| 4,000,000 | 64 | random | yes | dragonfly | 305.2 | 624.7 | 621.8 | 48.9% | 49.1% | 104.7% | 103.7% | +46.4% |
| 4,000,000 | 64 | random | yes | overkilldb | 305.2 | 426.6 | 410.4 | 71.5% | 74.3% | 39.8% | 34.5% | +0.0% |
| 4,000,000 | 64 | random | yes | overkilldb-slab | 305.2 | 426.4 | 410.4 | 71.6% | 74.3% | 39.7% | 34.5% | -0.1% |
| 4,000,000 | 64 | random | yes | valkey | 305.2 | 594.8 | 596.0 | 51.3% | 51.2% | 94.9% | 95.3% | +39.4% |
| 4,000,000 | 128 | random | yes | dragonfly | 549.3 | 869.5 | 865.9 | 63.2% | 63.4% | 58.3% | 57.6% | +29.6% |
| 4,000,000 | 128 | random | yes | overkilldb | 549.3 | 671.1 | 654.5 | 81.9% | 83.9% | 22.2% | 19.1% | +0.0% |
| 4,000,000 | 128 | random | yes | overkilldb-slab | 549.3 | 670.9 | 654.5 | 81.9% | 83.9% | 22.1% | 19.1% | +0.0% |
| 4,000,000 | 128 | random | yes | valkey | 549.3 | 962.9 | 962.1 | 57.0% | 57.1% | 75.3% | 75.2% | +43.5% |
| 4,000,000 | 256 | random | yes | dragonfly | 1,037.6 | 1,361.8 | 1,354.2 | 76.2% | 76.6% | 31.2% | 30.5% | +17.4% |
| 4,000,000 | 256 | random | yes | overkilldb | 1,037.6 | 1,160.1 | 1,142.5 | 89.4% | 90.8% | 11.8% | 10.1% | +0.0% |
| 4,000,000 | 256 | random | yes | overkilldb-slab | 1,037.6 | 1,281.9 | 1,264.5 | 80.9% | 82.1% | 23.5% | 21.9% | +10.5% |
| 4,000,000 | 256 | random | yes | valkey | 1,037.6 | 1,575.2 | 1,572.4 | 65.9% | 66.0% | 51.8% | 51.5% | +35.8% |
| 4,000,000 | mixed | random | yes | dragonfly | 490.2 | 825.9 | 820.1 | 59.4% | 59.8% | 68.5% | 67.3% | +34.8% |
| 4,000,000 | mixed | random | yes | overkilldb | 490.2 | 612.6 | 594.5 | 80.0% | 82.5% | 25.0% | 21.3% | +0.0% |
| 4,000,000 | mixed | random | yes | overkilldb-slab | 490.2 | 662.2 | 650.4 | 74.0% | 75.4% | 35.1% | 32.7% | +8.1% |
| 4,000,000 | mixed | random | yes | valkey | 490.2 | 800.9 | 803.4 | 61.2% | 61.0% | 63.4% | 63.9% | +30.7% |
| 4,000,000 | mixed | random | no | dragonfly | 490.2 | 703.4 | 698.1 | 69.7% | 70.2% | 43.5% | 42.4% | +20.8% |
| 4,000,000 | mixed | random | no | overkilldb | 490.2 | 582.4 | 564.5 | 84.2% | 86.8% | 18.8% | 15.2% | +0.0% |
| 4,000,000 | mixed | random | no | overkilldb-slab | 490.2 | 646.7 | 634.5 | 75.8% | 77.3% | 31.9% | 29.4% | +11.0% |
| 4,000,000 | mixed | random | no | valkey | 490.2 | 683.8 | 669.3 | 71.7% | 73.2% | 39.5% | 36.5% | +17.4% |

## memory: pipeline depth of the load

| keys | value B | content | TTL | target | pipeline | bytes/key (RSS) | spread | bytes/key (used_memory) | efficiency (RSS) | load ops/s |
|---|---|---|---|---|---|---|---|---|---|---|
| 1,000,000 | 32 | random | yes | dragonfly | 1 | 131.9 | ±0.1% (0.1%) | 130.6 | 36.4% | 207,384 |
| 1,000,000 | 32 | random | yes | overkilldb | 1 | 87.5 | ±0.4% (0.8%) | 76.1 | 54.9% | 277,982 |
| 1,000,000 | 32 | random | yes | overkilldb-slab | 1 | 87.2 | ±0.1% (0.3%) | 76.1 | 55.1% | 305,095 |
| 1,000,000 | 32 | random | yes | valkey | 1 | 124.3 | ±0.0% (0.1%) | 124.1 | 38.6% | 136,953 |
| 1,000,000 | 32 | random | yes | dragonfly | 16 | 132.9 | ±0.1% (0.2%) | 130.6 | 36.1% | 873,474 |
| 1,000,000 | 32 | random | yes | overkilldb | 16 | 92.4 | ±1.1% (2.3%) | 76.1 | 52.0% | 1,599,924 |
| 1,000,000 | 32 | random | yes | overkilldb-slab | 16 | 91.4 | ±0.1% (0.1%) | 76.2 | 52.5% | 1,594,404 |
| 1,000,000 | 32 | random | yes | valkey | 16 | 124.4 | ±0.0% (0.1%) | 124.0 | 38.6% | 787,263 |

## memory: churn

At 1,000,000 keys: load, delete a random 90% of the keys, wait for RSS to settle, then load as many new keys with 100B values. Memory columns are RSS minus the RSS of the empty server. "survivors, fresh" is a fresh server loaded with only the keys that survived the delete; "held / fresh" is the memory held after the delete as a multiple of that. A target named `<server>+<feature>` is the same server with an opt-in reclaim feature on.

| value B | content | TTL | target | loaded MB | after delete MB | used_memory after delete MB | live keys | settle s | survivors, fresh MB | held / fresh | spread | held / fresh (used_memory) | after reload MB | repeats |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 32 | random | yes | dragonfly | 125.8 | 125.9 | 69.6 | 100,000 | 0 | 10.4 | 12.13 | ±0.0% (0.1%) | 7.00 | 208.8 | 2 |
| 32 | random | yes | dragonfly+defragment | 125.9 | 126.5 | 69.6 | 100,000 | 0 | 10.3 | 12.27 | ±0.6% (1.2%) | 7.00 | 209.2 | 2 |
| 32 | random | yes | overkilldb | 83.1 | 32.3 | 14.9 | 100,000 | 0 | 11.6 | 2.79 | ±1.1% (2.3%) | 1.64 | 143.7 | 2 |
| 32 | random | yes | overkilldb-slab | 83.1 | 82.9 | 64.9 | 100,000 | 0 | 11.6 | 7.17 | ±0.5% (0.9%) | 7.16 | 220.9 | 2 |
| 32 | random | yes | valkey | 118.0 | 85.8 | 15.6 | 100,000 | 11 | 10.4 | 8.21 | ±0.3% (0.6%) | 1.54 | 256.3 | 2 |
| 32 | random | yes | valkey+activedefrag | 118.1 | 85.5 | 15.6 | 100,000 | 12 | 10.4 | 8.23 | ±0.8% (1.7%) | 1.54 | 256.2 | 2 |
| mixed | random | yes | dragonfly | 207.1 | 207.2 | 77.6 | 100,000 | 0 | 18.5 | 11.20 | ±0.7% (1.4%) | 4.33 | 290.0 | 2 |
| mixed | random | yes | dragonfly+defragment | 207.1 | 108.0 | 77.6 | 100,000 | 0 | 18.4 | 5.88 | ±0.0% (0.0%) | 4.33 | 190.4 | 2 |
| mixed | random | yes | overkilldb | 160.4 | 44.1 | 24.9 | 100,000 | 0 | 19.2 | 2.30 | ±0.5% (1.0%) | 1.65 | 153.4 | 2 |
| mixed | random | yes | overkilldb-slab | 173.2 | 172.5 | 163.9 | 100,000 | 0 | 20.6 | 8.36 | ±0.1% (0.2%) | 7.11 | 289.8 | 2 |
| mixed | random | yes | valkey | 200.3 | 174.2 | 23.8 | 100,000 | 0 | 18.7 | 9.30 | ±0.1% (0.3%) | 1.30 | 316.7 | 2 |
| mixed | random | yes | valkey+activedefrag | 200.6 | 94.8 | 23.8 | 100,000 | 8 | 18.6 | 5.09 | ±3.6% (7.2%) | 1.30 | 252.0 | 2 |

The same in percent. "payload deleted" is the share of the loaded payload that the delete removed; "memory returned" is the share of the loaded memory that was given back when RSS had settled (negative = it grew). Efficiency is payload / memory by RSS for what the server holds at that point.

| value B | content | TTL | target | payload deleted | memory returned (RSS) | memory returned (used_memory) | efficiency loaded | efficiency after delete | efficiency after reload | after delete vs overkilldb | after reload vs overkilldb |
|---|---|---|---|---|---|---|---|---|---|---|---|
| 32 | random | yes | dragonfly | 90.0% | -0.1% | 44.1% | 36.4% | 3.6% | 49.9% | +289.9% | +45.3% |
| 32 | random | yes | dragonfly+defragment | 90.0% | -0.5% | 44.1% | 36.4% | 3.6% | 49.8% | +291.9% | +45.6% |
| 32 | random | yes | overkilldb | 90.0% | 61.2% | 79.5% | 55.1% | 14.2% | 72.5% | +0.0% | +0.0% |
| 32 | random | yes | overkilldb-slab | 90.0% | 0.3% | 10.6% | 55.1% | 5.5% | 47.1% | +156.8% | +53.7% |
| 32 | random | yes | valkey | 90.0% | 27.3% | 86.8% | 38.8% | 5.3% | 40.6% | +165.6% | +78.3% |
| 32 | random | yes | valkey+activedefrag | 90.0% | 27.6% | 86.8% | 38.8% | 5.4% | 40.6% | +164.8% | +78.3% |
| mixed | random | yes | dragonfly | 90.0% | -0.1% | 62.1% | 59.2% | 5.9% | 38.5% | +370.3% | +89.1% |
| mixed | random | yes | dragonfly+defragment | 90.0% | 47.8% | 62.1% | 59.2% | 11.3% | 58.7% | +145.2% | +24.1% |
| mixed | random | yes | overkilldb | 90.0% | 72.5% | 83.2% | 76.4% | 27.7% | 72.9% | +0.0% | +0.0% |
| mixed | random | yes | overkilldb-slab | 90.0% | 0.4% | 4.5% | 70.8% | 7.1% | 38.6% | +291.5% | +88.9% |
| mixed | random | yes | valkey | 90.0% | 13.1% | 88.1% | 61.2% | 7.0% | 35.3% | +295.3% | +106.5% |
| mixed | random | yes | valkey+activedefrag | 90.0% | 52.7% | 88.1% | 61.1% | 12.9% | 44.4% | +115.2% | +64.3% |

## warnings

- pipeline k1000000-v32-ttl-p16 random overkilldb: repeats differ by 2.3% (93.5, 91.4)
- churn k1000000-v32-ttl random overkilldb RSS after the delete (MB): repeats differ by 1.2% (32.5, 32.1)
- churn k1000000-vmixed-ttl random valkey+activedefrag RSS after the delete (MB): repeats differ by 6.7% (91.6, 98.0)

## environment

```
targets: overkilldb overkilldb-slab valkey dragonfly
suite=memory
host_os=Darwin 23.5.0 arm64
docker_server=24.0.6
docker_os=Docker Desktop
docker_kernel=6.4.16-linuxkit
docker_ncpu=8
docker_mem_bytes=8232906752
host_cpu=Apple M1 Pro
thp=always [madvise] never
memtier=memtier_benchmark v=2.6.2 sha=00000000:0 bits=64 libevent=2.1.12-stable openssl=OpenSSL 3.0.2 15 Mar 2022 prometheus=yes
server_cpus=0-1 client_cpus=2-7
static: key_counts=1000000 4000000 cells=8:ttl 32:ttl 64:ttl 128:ttl 256:ttl 1024:ttl 32:nottl mixed:ttl mixed:nottl
mixed value sizes (memtier --data-size-list): 20:4,45:4,70:3,110:3,150:2,210:2,300:1,430:1 (mean 112.5000 bytes)
value content: random
baseline for relative cost: overkilldb
load: memtier threads=4 clients=25 conns=100 pipeline=1 key_bytes=16 ttl_seconds=3600 key pattern P, every key written once
pipeline part: cell=32:ttl keys=1000000 pipelines=1,16
churn: cells=32:ttl mixed:ttl keys=1000000 delete_pct=90 seed=1 reload_value_bytes=100 reclaim_rows=1
settle: window=10s pct=1 max=180s
headroom_mb=2048

== invocation rand-slab-pipeline ==
run_id=rand-slab-pipeline
date_utc=2026-12-21T15:51:09Z
targets: overkilldb-slab valkey dragonfly
parts: pipeline (repeats=2)
source: 970aa87789520c36d8e3f1eb29e93c0d933ff087
server source last changed in: a2b7330d43ec959cb37e4418e1b06c22c5df2d24
images:
  docker.dragonflydb.io/dragonflydb/dragonfly:v2.2.1 docker.dragonflydb.io/dragonflydb/dragonfly@sha256:5fb33b152ccf54d304e1914cb6b94e0a18f06a70140762f50ed51a63de49c858
  okbench-overkilldb:local sha256:d7b92eb9d37027202bf70b0e4b87fb5c292369f9dc234b0ec710030bc41aa1b2
  redislabs/memtier_benchmark:2.6.2 redislabs/memtier_benchmark@sha256:f7bf8bb665100443e5737a02cf0ce0566d731084aafd2fe76d5e3a38f3a95d7b
  valkey/valkey:9.2.2 valkey/valkey@sha256:1789cb9924bde095461d6d1f4543deefa5929aaff7808a86f4b8f0f275a60b91
server command lines and settings changed at run time:
  dragonfly: docker.dragonflydb.io/dragonflydb/dragonfly:v2.2.1 ["dragonfly","--logtostderr","--port=7381","--bind=127.0.0.1","--proactor_threads=2","--dbfilename=","--version_check=false"]
  overkilldb-slab: okbench-overkilldb:local ["overkilldb","--port","7383","--bind","127.0.0.1","--threads","2","--exact-queue-size"]
  valkey: valkey/valkey:9.2.2 ["valkey-server","--port","7380","--bind","127.0.0.1","--save","","--appendonly","no","--io-threads","2","--latency-tracking","no"]
machine state at start:
  load_average=3.89 4.83 5.07
  docker_host_mem_available_mb=6953
  container okbench-client cpu=0.00% mem=260KiB / 7.667GiB
machine state at end:
  load_average=8.87 6.18 5.56
  docker_host_mem_available_mb=6918
  container okbench-client cpu=0.00% mem=344KiB / 7.667GiB
memory of the docker host before each cell:
  15:49:42Z pipeline/k1000000-v32-ttl-p1/overkilldb-slab/rep1: available=6956MB estimated_need=154MB headroom=2048MB; other containers: 
  15:49:47Z pipeline/k1000000-v32-ttl-p1/valkey/rep1: available=6949MB estimated_need=154MB headroom=2048MB; other containers: 
  15:50:04Z pipeline/k1000000-v32-ttl-p1/dragonfly/rep1: available=6918MB estimated_need=154MB headroom=2048MB; other containers: 
  15:50:25Z pipeline/k1000000-v32-ttl-p16/overkilldb-slab/rep1: available=6910MB estimated_need=154MB headroom=2048MB; other containers: 
  15:50:27Z pipeline/k1000000-v32-ttl-p16/valkey/rep1: available=6910MB estimated_need=154MB headroom=2048MB; other containers: 
  15:50:31Z pipeline/k1000000-v32-ttl-p16/dragonfly/rep1: available=6904MB estimated_need=154MB headroom=2048MB; other containers: 
  15:50:35Z pipeline/k1000000-v32-ttl-p1/overkilldb-slab/rep2: available=6920MB estimated_need=154MB headroom=2048MB; other containers: 
  15:50:41Z pipeline/k1000000-v32-ttl-p1/valkey/rep2: available=6920MB estimated_need=154MB headroom=2048MB; other containers: 
  15:50:50Z pipeline/k1000000-v32-ttl-p1/dragonfly/rep2: available=6922MB estimated_need=154MB headroom=2048MB; other containers: 
  15:50:58Z pipeline/k1000000-v32-ttl-p16/overkilldb-slab/rep2: available=6916MB estimated_need=154MB headroom=2048MB; other containers: 
  15:51:00Z pipeline/k1000000-v32-ttl-p16/valkey/rep2: available=6919MB estimated_need=154MB headroom=2048MB; other containers: 
  15:51:04Z pipeline/k1000000-v32-ttl-p16/dragonfly/rep2: available=6916MB estimated_need=154MB headroom=2048MB; other containers: 

== invocation rand-log-pipeline ==
run_id=rand-log-pipeline
date_utc=2026-12-21T15:51:38Z
targets: overkilldb
parts: pipeline (repeats=2)
source: 09ef185c0aebfd8ec1c0cae8383992df5875d9c2
server source last changed in: 09ef185c0aebfd8ec1c0cae8383992df5875d9c2
images:
  docker.dragonflydb.io/dragonflydb/dragonfly:v2.2.1 docker.dragonflydb.io/dragonflydb/dragonfly@sha256:5fb33b152ccf54d304e1914cb6b94e0a18f06a70140762f50ed51a63de49c858
  okbench-overkilldb:local sha256:def1f2bbe3072918989055f3862459b4fef9f7c7a6136453d76953dff411e1ed
  redislabs/memtier_benchmark:2.6.2 redislabs/memtier_benchmark@sha256:f7bf8bb665100443e5737a02cf0ce0566d731084aafd2fe76d5e3a38f3a95d7b
  valkey/valkey:9.2.2 valkey/valkey@sha256:1789cb9924bde095461d6d1f4543deefa5929aaff7808a86f4b8f0f275a60b91
server command lines and settings changed at run time:
  overkilldb: okbench-overkilldb:local ["overkilldb","--port","7383","--bind","127.0.0.1","--threads","2","--exact-queue-size"]
machine state at start:
  load_average=7.83 6.04 5.52
  docker_host_mem_available_mb=6926
  container okbench-client cpu=0.00% mem=260KiB / 7.667GiB
machine state at end:
  load_average=7.34 6.06 5.53
  docker_host_mem_available_mb=6926
  container okbench-client cpu=0.00% mem=308KiB / 7.667GiB
memory of the docker host before each cell:
  15:51:19Z pipeline/k1000000-v32-ttl-p1/overkilldb/rep1: available=6925MB estimated_need=154MB headroom=2048MB; other containers: 
  15:51:26Z pipeline/k1000000-v32-ttl-p16/overkilldb/rep1: available=6916MB estimated_need=154MB headroom=2048MB; other containers: 
  15:51:28Z pipeline/k1000000-v32-ttl-p1/overkilldb/rep2: available=6913MB estimated_need=154MB headroom=2048MB; other containers: 
  15:51:34Z pipeline/k1000000-v32-ttl-p16/overkilldb/rep2: available=6921MB estimated_need=154MB headroom=2048MB; other containers: 

== invocation rand-slab-static ==
run_id=rand-slab-static
date_utc=2026-12-21T16:18:59Z
targets: overkilldb-slab valkey dragonfly
parts: static (repeats=2)
source: 970aa87789520c36d8e3f1eb29e93c0d933ff087
server source last changed in: a2b7330d43ec959cb37e4418e1b06c22c5df2d24
images:
  docker.dragonflydb.io/dragonflydb/dragonfly:v2.2.1 docker.dragonflydb.io/dragonflydb/dragonfly@sha256:5fb33b152ccf54d304e1914cb6b94e0a18f06a70140762f50ed51a63de49c858
  okbench-overkilldb:local sha256:d7b92eb9d37027202bf70b0e4b87fb5c292369f9dc234b0ec710030bc41aa1b2
  redislabs/memtier_benchmark:2.6.2 redislabs/memtier_benchmark@sha256:f7bf8bb665100443e5737a02cf0ce0566d731084aafd2fe76d5e3a38f3a95d7b
  valkey/valkey:9.2.2 valkey/valkey@sha256:1789cb9924bde095461d6d1f4543deefa5929aaff7808a86f4b8f0f275a60b91
server command lines and settings changed at run time:
  dragonfly: docker.dragonflydb.io/dragonflydb/dragonfly:v2.2.1 ["dragonfly","--logtostderr","--port=7381","--bind=127.0.0.1","--proactor_threads=2","--dbfilename=","--version_check=false"]
  overkilldb-slab: okbench-overkilldb:local ["overkilldb","--port","7383","--bind","127.0.0.1","--threads","2","--exact-queue-size"]
  valkey: valkey/valkey:9.2.2 ["valkey-server","--port","7380","--bind","127.0.0.1","--save","","--appendonly","no","--io-threads","2","--latency-tracking","no"]
machine state at start:
  load_average=6.83 5.97 5.50
  docker_host_mem_available_mb=6922
  container okbench-client cpu=0.00% mem=256KiB / 7.667GiB
machine state at end:
  load_average=9.79 9.91 9.21
  docker_host_mem_available_mb=6930
  container okbench-client cpu=0.00% mem=604KiB / 7.667GiB
memory of the docker host before each cell:
  15:51:45Z static/k1000000-v8-ttl/overkilldb-slab/rep1: available=6932MB estimated_need=125MB headroom=2048MB; other containers: 
  15:51:51Z static/k1000000-v8-ttl/valkey/rep1: available=6922MB estimated_need=125MB headroom=2048MB; other containers: 
  15:52:01Z static/k1000000-v8-ttl/dragonfly/rep1: available=6917MB estimated_need=125MB headroom=2048MB; other containers: 
  15:52:08Z static/k1000000-v32-ttl/overkilldb-slab/rep1: available=6918MB estimated_need=154MB headroom=2048MB; other containers: 
  15:52:14Z static/k1000000-v32-ttl/valkey/rep1: available=6921MB estimated_need=154MB headroom=2048MB; other containers: 
  15:52:23Z static/k1000000-v32-ttl/dragonfly/rep1: available=6918MB estimated_need=154MB headroom=2048MB; other containers: 
  15:52:30Z static/k1000000-v64-ttl/overkilldb-slab/rep1: available=6925MB estimated_need=194MB headroom=2048MB; other containers: 
  15:52:36Z static/k1000000-v64-ttl/valkey/rep1: available=6924MB estimated_need=194MB headroom=2048MB; other containers: 
  15:52:45Z static/k1000000-v64-ttl/dragonfly/rep1: available=6923MB estimated_need=194MB headroom=2048MB; other containers: 
  15:52:52Z static/k1000000-v128-ttl/overkilldb-slab/rep1: available=6926MB estimated_need=273MB headroom=2048MB; other containers: 
  15:52:57Z static/k1000000-v128-ttl/valkey/rep1: available=6928MB estimated_need=273MB headroom=2048MB; other containers: 
  15:53:07Z static/k1000000-v128-ttl/dragonfly/rep1: available=6916MB estimated_need=273MB headroom=2048MB; other containers: 
  15:53:13Z static/k1000000-v256-ttl/overkilldb-slab/rep1: available=6920MB estimated_need=432MB headroom=2048MB; other containers: 
  15:53:19Z static/k1000000-v256-ttl/valkey/rep1: available=6928MB estimated_need=432MB headroom=2048MB; other containers: 
  15:53:28Z static/k1000000-v256-ttl/dragonfly/rep1: available=6919MB estimated_need=432MB headroom=2048MB; other containers: 
  15:53:36Z static/k1000000-v1024-ttl/overkilldb-slab/rep1: available=6919MB estimated_need=1384MB headroom=2048MB; other containers: 
  15:53:44Z static/k1000000-v1024-ttl/valkey/rep1: available=6919MB estimated_need=1384MB headroom=2048MB; other containers: 
  15:53:56Z static/k1000000-v1024-ttl/dragonfly/rep1: available=6920MB estimated_need=1384MB headroom=2048MB; other containers: 
  15:54:04Z static/k1000000-v32-nottl/overkilldb-slab/rep1: available=6920MB estimated_need=154MB headroom=2048MB; other containers: 
  15:54:09Z static/k1000000-v32-nottl/valkey/rep1: available=6921MB estimated_need=154MB headroom=2048MB; other containers: 
  15:54:19Z static/k1000000-v32-nottl/dragonfly/rep1: available=6918MB estimated_need=154MB headroom=2048MB; other containers: 
  15:54:27Z static/k1000000-vmixed-ttl/overkilldb-slab/rep1: available=6919MB estimated_need=254MB headroom=2048MB; other containers: 
  15:54:33Z static/k1000000-vmixed-ttl/valkey/rep1: available=6924MB estimated_need=254MB headroom=2048MB; other containers: 
  15:54:43Z static/k1000000-vmixed-ttl/dragonfly/rep1: available=6927MB estimated_need=254MB headroom=2048MB; other containers: 
  15:54:49Z static/k1000000-vmixed-nottl/overkilldb-slab/rep1: available=6921MB estimated_need=254MB headroom=2048MB; other containers: 
  15:54:55Z static/k1000000-vmixed-nottl/valkey/rep1: available=6919MB estimated_need=254MB headroom=2048MB; other containers: 
  15:55:03Z static/k1000000-vmixed-nottl/dragonfly/rep1: available=6922MB estimated_need=254MB headroom=2048MB; other containers: 
  15:55:10Z static/k4000000-v8-ttl/overkilldb-slab/rep1: available=6921MB estimated_need=500MB headroom=2048MB; other containers: 
  15:55:26Z static/k4000000-v8-ttl/valkey/rep1: available=6923MB estimated_need=500MB headroom=2048MB; other containers: 
  15:55:55Z static/k4000000-v8-ttl/dragonfly/rep1: available=6928MB estimated_need=500MB headroom=2048MB; other containers: 
  15:56:16Z static/k4000000-v32-ttl/overkilldb-slab/rep1: available=6918MB estimated_need=619MB headroom=2048MB; other containers: 
  15:56:33Z static/k4000000-v32-ttl/valkey/rep1: available=6925MB estimated_need=619MB headroom=2048MB; other containers: 
  15:57:04Z static/k4000000-v32-ttl/dragonfly/rep1: available=6923MB estimated_need=619MB headroom=2048MB; other containers: 
  15:57:26Z static/k4000000-v64-ttl/overkilldb-slab/rep1: available=6931MB estimated_need=778MB headroom=2048MB; other containers: 
  15:57:42Z static/k4000000-v64-ttl/valkey/rep1: available=6932MB estimated_need=778MB headroom=2048MB; other containers: 
  15:58:13Z static/k4000000-v64-ttl/dragonfly/rep1: available=6927MB estimated_need=778MB headroom=2048MB; other containers: 
  15:58:34Z static/k4000000-v128-ttl/overkilldb-slab/rep1: available=6936MB estimated_need=1095MB headroom=2048MB; other containers: 
  15:58:51Z static/k4000000-v128-ttl/valkey/rep1: available=6937MB estimated_need=1095MB headroom=2048MB; other containers: 
  15:59:23Z static/k4000000-v128-ttl/dragonfly/rep1: available=6937MB estimated_need=1095MB headroom=2048MB; other containers: 
  15:59:45Z static/k4000000-v256-ttl/overkilldb-slab/rep1: available=6933MB estimated_need=1730MB headroom=2048MB; other containers: 
  16:00:03Z static/k4000000-v256-ttl/valkey/rep1: available=6932MB estimated_need=1730MB headroom=2048MB; other containers: 
  16:00:41Z static/k4000000-v256-ttl/dragonfly/rep1: available=6932MB estimated_need=1730MB headroom=2048MB; other containers: 
  16:01:12Z static/k4000000-v1024-ttl/overkilldb-slab/rep1: skipped, available=6928MB estimated_need=5538MB headroom=2048MB; other containers: 
  16:01:12Z static/k4000000-v1024-ttl/valkey/rep1: skipped, available=6930MB estimated_need=5538MB headroom=2048MB; other containers: 
  16:01:13Z static/k4000000-v1024-ttl/dragonfly/rep1: skipped, available=6932MB estimated_need=5538MB headroom=2048MB; other containers: 
  16:01:13Z static/k4000000-v32-nottl/overkilldb-slab/rep1: available=6938MB estimated_need=619MB headroom=2048MB; other containers: 
  16:01:31Z static/k4000000-v32-nottl/valkey/rep1: available=6929MB estimated_need=619MB headroom=2048MB; other containers: 
  16:02:05Z static/k4000000-v32-nottl/dragonfly/rep1: available=6932MB estimated_need=619MB headroom=2048MB; other containers: 
  16:02:27Z static/k4000000-vmixed-ttl/overkilldb-slab/rep1: available=6936MB estimated_need=1018MB headroom=2048MB; other containers: 
  16:02:47Z static/k4000000-vmixed-ttl/valkey/rep1: available=6939MB estimated_need=1018MB headroom=2048MB; other containers: 
  16:03:20Z static/k4000000-vmixed-ttl/dragonfly/rep1: available=6933MB estimated_need=1018MB headroom=2048MB; other containers: 
  16:03:45Z static/k4000000-vmixed-nottl/overkilldb-slab/rep1: available=6936MB estimated_need=1018MB headroom=2048MB; other containers: 
  16:04:04Z static/k4000000-vmixed-nottl/valkey/rep1: available=6935MB estimated_need=1018MB headroom=2048MB; other containers: 
  16:04:40Z static/k4000000-vmixed-nottl/dragonfly/rep1: available=6927MB estimated_need=1018MB headroom=2048MB; other containers: 
  16:05:03Z static/k1000000-v8-ttl/overkilldb-slab/rep2: available=6929MB estimated_need=125MB headroom=2048MB; other containers: 
  16:05:08Z static/k1000000-v8-ttl/valkey/rep2: available=6934MB estimated_need=125MB headroom=2048MB; other containers: 
  16:05:18Z static/k1000000-v8-ttl/dragonfly/rep2: available=6935MB estimated_need=125MB headroom=2048MB; other containers: 
  16:05:25Z static/k1000000-v32-ttl/overkilldb-slab/rep2: available=6931MB estimated_need=154MB headroom=2048MB; other containers: 
  16:05:30Z static/k1000000-v32-ttl/valkey/rep2: available=6934MB estimated_need=154MB headroom=2048MB; other containers: 
  16:05:40Z static/k1000000-v32-ttl/dragonfly/rep2: available=6938MB estimated_need=154MB headroom=2048MB; other containers: 
  16:05:47Z static/k1000000-v64-ttl/overkilldb-slab/rep2: available=6934MB estimated_need=194MB headroom=2048MB; other containers: 
  16:05:52Z static/k1000000-v64-ttl/valkey/rep2: available=6935MB estimated_need=194MB headroom=2048MB; other containers: 
  16:06:03Z static/k1000000-v64-ttl/dragonfly/rep2: available=6931MB estimated_need=194MB headroom=2048MB; other containers: 
  16:06:11Z static/k1000000-v128-ttl/overkilldb-slab/rep2: available=6931MB estimated_need=273MB headroom=2048MB; other containers: 
  16:06:18Z static/k1000000-v128-ttl/valkey/rep2: available=6933MB estimated_need=273MB headroom=2048MB; other containers: 
  16:06:33Z static/k1000000-v128-ttl/dragonfly/rep2: available=6936MB estimated_need=273MB headroom=2048MB; other containers: 
  16:06:43Z static/k1000000-v256-ttl/overkilldb-slab/rep2: available=6931MB estimated_need=432MB headroom=2048MB; other containers: 
  16:06:49Z static/k1000000-v256-ttl/valkey/rep2: available=6936MB estimated_need=432MB headroom=2048MB; other containers: 
  16:07:00Z static/k1000000-v256-ttl/dragonfly/rep2: available=6932MB estimated_need=432MB headroom=2048MB; other containers: 
  16:07:08Z static/k1000000-v1024-ttl/overkilldb-slab/rep2: available=6930MB estimated_need=1384MB headroom=2048MB; other containers: 
  16:07:16Z static/k1000000-v1024-ttl/valkey/rep2: available=6934MB estimated_need=1384MB headroom=2048MB; other containers: 
  16:07:27Z static/k1000000-v1024-ttl/dragonfly/rep2: available=6933MB estimated_need=1384MB headroom=2048MB; other containers: 
  16:07:36Z static/k1000000-v32-nottl/overkilldb-slab/rep2: available=6926MB estimated_need=154MB headroom=2048MB; other containers: 
  16:07:41Z static/k1000000-v32-nottl/valkey/rep2: available=6929MB estimated_need=154MB headroom=2048MB; other containers: 
  16:07:51Z static/k1000000-v32-nottl/dragonfly/rep2: available=6929MB estimated_need=154MB headroom=2048MB; other containers: 
  16:07:59Z static/k1000000-vmixed-ttl/overkilldb-slab/rep2: available=6938MB estimated_need=254MB headroom=2048MB; other containers: 
  16:08:04Z static/k1000000-vmixed-ttl/valkey/rep2: available=6930MB estimated_need=254MB headroom=2048MB; other containers: 
  16:08:15Z static/k1000000-vmixed-ttl/dragonfly/rep2: available=6933MB estimated_need=254MB headroom=2048MB; other containers: 
  16:08:23Z static/k1000000-vmixed-nottl/overkilldb-slab/rep2: available=6934MB estimated_need=254MB headroom=2048MB; other containers: 
  16:08:28Z static/k1000000-vmixed-nottl/valkey/rep2: available=6934MB estimated_need=254MB headroom=2048MB; other containers: 
  16:08:38Z static/k1000000-vmixed-nottl/dragonfly/rep2: available=6929MB estimated_need=254MB headroom=2048MB; other containers: 
  16:08:46Z static/k4000000-v8-ttl/overkilldb-slab/rep2: available=6935MB estimated_need=500MB headroom=2048MB; other containers: 
  16:09:04Z static/k4000000-v8-ttl/valkey/rep2: available=6930MB estimated_need=500MB headroom=2048MB; other containers: 
  16:09:37Z static/k4000000-v8-ttl/dragonfly/rep2: available=6933MB estimated_need=500MB headroom=2048MB; other containers: 
  16:10:00Z static/k4000000-v32-ttl/overkilldb-slab/rep2: available=6930MB estimated_need=619MB headroom=2048MB; other containers: 
  16:10:18Z static/k4000000-v32-ttl/valkey/rep2: available=6930MB estimated_need=619MB headroom=2048MB; other containers: 
  16:10:50Z static/k4000000-v32-ttl/dragonfly/rep2: available=6937MB estimated_need=619MB headroom=2048MB; other containers: 
  16:11:14Z static/k4000000-v64-ttl/overkilldb-slab/rep2: available=6934MB estimated_need=778MB headroom=2048MB; other containers: 
  16:11:34Z static/k4000000-v64-ttl/valkey/rep2: available=6939MB estimated_need=778MB headroom=2048MB; other containers: 
  16:12:07Z static/k4000000-v64-ttl/dragonfly/rep2: available=6934MB estimated_need=778MB headroom=2048MB; other containers: 
  16:12:31Z static/k4000000-v128-ttl/overkilldb-slab/rep2: available=6936MB estimated_need=1095MB headroom=2048MB; other containers: 
  16:12:51Z static/k4000000-v128-ttl/valkey/rep2: available=6936MB estimated_need=1095MB headroom=2048MB; other containers: 
  16:13:24Z static/k4000000-v128-ttl/dragonfly/rep2: available=6931MB estimated_need=1095MB headroom=2048MB; other containers: 
  16:13:49Z static/k4000000-v256-ttl/overkilldb-slab/rep2: available=6937MB estimated_need=1730MB headroom=2048MB; other containers: 
  16:14:10Z static/k4000000-v256-ttl/valkey/rep2: available=6938MB estimated_need=1730MB headroom=2048MB; other containers: 
  16:14:46Z static/k4000000-v256-ttl/dragonfly/rep2: available=6943MB estimated_need=1730MB headroom=2048MB; other containers: 
  16:15:12Z static/k4000000-v1024-ttl/overkilldb-slab/rep2: skipped, available=6938MB estimated_need=5538MB headroom=2048MB; other containers: 
  16:15:13Z static/k4000000-v1024-ttl/valkey/rep2: skipped, available=6938MB estimated_need=5538MB headroom=2048MB; other containers: 
  16:15:13Z static/k4000000-v1024-ttl/dragonfly/rep2: skipped, available=6935MB estimated_need=5538MB headroom=2048MB; other containers: 
  16:15:13Z static/k4000000-v32-nottl/overkilldb-slab/rep2: available=6940MB estimated_need=619MB headroom=2048MB; other containers: 
  16:15:31Z static/k4000000-v32-nottl/valkey/rep2: available=6937MB estimated_need=619MB headroom=2048MB; other containers: 
  16:16:03Z static/k4000000-v32-nottl/dragonfly/rep2: available=6941MB estimated_need=619MB headroom=2048MB; other containers: 
  16:16:25Z static/k4000000-vmixed-ttl/overkilldb-slab/rep2: available=6936MB estimated_need=1018MB headroom=2048MB; other containers: 
  16:16:44Z static/k4000000-vmixed-ttl/valkey/rep2: available=6938MB estimated_need=1018MB headroom=2048MB; other containers: 
  16:17:18Z static/k4000000-vmixed-ttl/dragonfly/rep2: available=6933MB estimated_need=1018MB headroom=2048MB; other containers: 
  16:17:45Z static/k4000000-vmixed-nottl/overkilldb-slab/rep2: available=6932MB estimated_need=1018MB headroom=2048MB; other containers: 
  16:18:03Z static/k4000000-vmixed-nottl/valkey/rep2: available=6936MB estimated_need=1018MB headroom=2048MB; other containers: 
  16:18:35Z static/k4000000-vmixed-nottl/dragonfly/rep2: available=6932MB estimated_need=1018MB headroom=2048MB; other containers: 

== invocation rand-log-static ==
run_id=rand-log-static
date_utc=2026-12-21T16:26:04Z
targets: overkilldb
parts: static (repeats=2)
source: 09ef185c0aebfd8ec1c0cae8383992df5875d9c2
server source last changed in: 09ef185c0aebfd8ec1c0cae8383992df5875d9c2
images:
  docker.dragonflydb.io/dragonflydb/dragonfly:v2.2.1 docker.dragonflydb.io/dragonflydb/dragonfly@sha256:5fb33b152ccf54d304e1914cb6b94e0a18f06a70140762f50ed51a63de49c858
  okbench-overkilldb:local sha256:def1f2bbe3072918989055f3862459b4fef9f7c7a6136453d76953dff411e1ed
  redislabs/memtier_benchmark:2.6.2 redislabs/memtier_benchmark@sha256:f7bf8bb665100443e5737a02cf0ce0566d731084aafd2fe76d5e3a38f3a95d7b
  valkey/valkey:9.2.2 valkey/valkey@sha256:1789cb9924bde095461d6d1f4543deefa5929aaff7808a86f4b8f0f275a60b91
server command lines and settings changed at run time:
  overkilldb: okbench-overkilldb:local ["overkilldb","--port","7383","--bind","127.0.0.1","--threads","2","--exact-queue-size"]
machine state at start:
  load_average=8.97 9.73 9.15
  docker_host_mem_available_mb=6936
  container okbench-client cpu=0.00% mem=264KiB / 7.667GiB
machine state at end:
  load_average=9.81 10.00 9.59
  docker_host_mem_available_mb=6932
  container okbench-client cpu=0.00% mem=404KiB / 7.667GiB
memory of the docker host before each cell:
  16:19:11Z static/k1000000-v8-ttl/overkilldb/rep1: available=6929MB estimated_need=125MB headroom=2048MB; other containers: 
  16:19:17Z static/k1000000-v32-ttl/overkilldb/rep1: available=6933MB estimated_need=154MB headroom=2048MB; other containers: 
  16:19:23Z static/k1000000-v64-ttl/overkilldb/rep1: available=6929MB estimated_need=194MB headroom=2048MB; other containers: 
  16:19:28Z static/k1000000-v128-ttl/overkilldb/rep1: available=6929MB estimated_need=273MB headroom=2048MB; other containers: 
  16:19:34Z static/k1000000-v256-ttl/overkilldb/rep1: available=6935MB estimated_need=432MB headroom=2048MB; other containers: 
  16:19:40Z static/k1000000-v1024-ttl/overkilldb/rep1: available=6931MB estimated_need=1384MB headroom=2048MB; other containers: 
  16:19:46Z static/k1000000-v32-nottl/overkilldb/rep1: available=6928MB estimated_need=154MB headroom=2048MB; other containers: 
  16:19:52Z static/k1000000-vmixed-ttl/overkilldb/rep1: available=6933MB estimated_need=254MB headroom=2048MB; other containers: 
  16:19:58Z static/k1000000-vmixed-nottl/overkilldb/rep1: available=6934MB estimated_need=254MB headroom=2048MB; other containers: 
  16:20:04Z static/k4000000-v8-ttl/overkilldb/rep1: available=6928MB estimated_need=500MB headroom=2048MB; other containers: 
  16:20:21Z static/k4000000-v32-ttl/overkilldb/rep1: available=6924MB estimated_need=619MB headroom=2048MB; other containers: 
  16:20:40Z static/k4000000-v64-ttl/overkilldb/rep1: available=6935MB estimated_need=778MB headroom=2048MB; other containers: 
  16:20:59Z static/k4000000-v128-ttl/overkilldb/rep1: available=6927MB estimated_need=1095MB headroom=2048MB; other containers: 
  16:21:18Z static/k4000000-v256-ttl/overkilldb/rep1: available=6930MB estimated_need=1730MB headroom=2048MB; other containers: 
  16:21:39Z static/k4000000-v1024-ttl/overkilldb/rep1: skipped, available=6932MB estimated_need=5538MB headroom=2048MB; other containers: 
  16:21:39Z static/k4000000-v32-nottl/overkilldb/rep1: available=6932MB estimated_need=619MB headroom=2048MB; other containers: 
  16:21:57Z static/k4000000-vmixed-ttl/overkilldb/rep1: available=6930MB estimated_need=1018MB headroom=2048MB; other containers: 
  16:22:17Z static/k4000000-vmixed-nottl/overkilldb/rep1: available=6931MB estimated_need=1018MB headroom=2048MB; other containers: 
  16:22:35Z static/k1000000-v8-ttl/overkilldb/rep2: available=6925MB estimated_need=125MB headroom=2048MB; other containers: 
  16:22:41Z static/k1000000-v32-ttl/overkilldb/rep2: available=6927MB estimated_need=154MB headroom=2048MB; other containers: 
  16:22:46Z static/k1000000-v64-ttl/overkilldb/rep2: available=6930MB estimated_need=194MB headroom=2048MB; other containers: 
  16:22:52Z static/k1000000-v128-ttl/overkilldb/rep2: available=6931MB estimated_need=273MB headroom=2048MB; other containers: 
  16:22:59Z static/k1000000-v256-ttl/overkilldb/rep2: available=6925MB estimated_need=432MB headroom=2048MB; other containers: 
  16:23:06Z static/k1000000-v1024-ttl/overkilldb/rep2: available=6925MB estimated_need=1384MB headroom=2048MB; other containers: 
  16:23:12Z static/k1000000-v32-nottl/overkilldb/rep2: available=6935MB estimated_need=154MB headroom=2048MB; other containers: 
  16:23:18Z static/k1000000-vmixed-ttl/overkilldb/rep2: available=6927MB estimated_need=254MB headroom=2048MB; other containers: 
  16:23:24Z static/k1000000-vmixed-nottl/overkilldb/rep2: available=6928MB estimated_need=254MB headroom=2048MB; other containers: 
  16:23:31Z static/k4000000-v8-ttl/overkilldb/rep2: available=6929MB estimated_need=500MB headroom=2048MB; other containers: 
  16:23:50Z static/k4000000-v32-ttl/overkilldb/rep2: available=6933MB estimated_need=619MB headroom=2048MB; other containers: 
  16:24:08Z static/k4000000-v64-ttl/overkilldb/rep2: available=6931MB estimated_need=778MB headroom=2048MB; other containers: 
  16:24:26Z static/k4000000-v128-ttl/overkilldb/rep2: available=6926MB estimated_need=1095MB headroom=2048MB; other containers: 
  16:24:45Z static/k4000000-v256-ttl/overkilldb/rep2: available=6929MB estimated_need=1730MB headroom=2048MB; other containers: 
  16:25:06Z static/k4000000-v1024-ttl/overkilldb/rep2: skipped, available=6932MB estimated_need=5538MB headroom=2048MB; other containers: 
  16:25:06Z static/k4000000-v32-nottl/overkilldb/rep2: available=6928MB estimated_need=619MB headroom=2048MB; other containers: 
  16:25:25Z static/k4000000-vmixed-ttl/overkilldb/rep2: available=6925MB estimated_need=1018MB headroom=2048MB; other containers: 
  16:25:44Z static/k4000000-vmixed-nottl/overkilldb/rep2: available=6928MB estimated_need=1018MB headroom=2048MB; other containers: 

== invocation rand-slab-churn ==
run_id=rand-slab-churn
date_utc=2026-12-21T16:47:02Z
targets: overkilldb-slab valkey dragonfly
parts: churn (repeats=2)
source: 970aa87789520c36d8e3f1eb29e93c0d933ff087
server source last changed in: a2b7330d43ec959cb37e4418e1b06c22c5df2d24
images:
  docker.dragonflydb.io/dragonflydb/dragonfly:v2.2.1 docker.dragonflydb.io/dragonflydb/dragonfly@sha256:5fb33b152ccf54d304e1914cb6b94e0a18f06a70140762f50ed51a63de49c858
  okbench-overkilldb:local sha256:d7b92eb9d37027202bf70b0e4b87fb5c292369f9dc234b0ec710030bc41aa1b2
  redislabs/memtier_benchmark:2.6.2 redislabs/memtier_benchmark@sha256:f7bf8bb665100443e5737a02cf0ce0566d731084aafd2fe76d5e3a38f3a95d7b
  valkey/valkey:9.2.2 valkey/valkey@sha256:1789cb9924bde095461d6d1f4543deefa5929aaff7808a86f4b8f0f275a60b91
server command lines and settings changed at run time:
  dragonfly: after the delete step: MEMORY DEFRAGMENT
  dragonfly: docker.dragonflydb.io/dragonflydb/dragonfly:v2.2.1 ["dragonfly","--logtostderr","--port=7381","--bind=127.0.0.1","--proactor_threads=2","--dbfilename=","--version_check=false"]
  overkilldb-slab: okbench-overkilldb:local ["overkilldb","--port","7383","--bind","127.0.0.1","--threads","2","--exact-queue-size"]
  valkey: after start: CONFIG SET activedefrag yes
  valkey: valkey/valkey:9.2.2 ["valkey-server","--port","7380","--bind","127.0.0.1","--save","","--appendonly","no","--io-threads","2","--latency-tracking","no"]
machine state at start:
  load_average=9.40 9.90 9.56
  docker_host_mem_available_mb=6929
  container okbench-client cpu=0.00% mem=260KiB / 7.667GiB
machine state at end:
  load_average=6.72 8.17 8.37
  docker_host_mem_available_mb=6931
  container okbench-client cpu=0.00% mem=712KiB / 7.667GiB
memory of the docker host before each cell:
  16:26:16Z churn/k1000000-v32-ttl/overkilldb-slab/rep1: available=6925MB estimated_need=294MB headroom=2048MB; other containers: 
  16:27:11Z churn/k1000000-v32-ttl/valkey/rep1: available=6930MB estimated_need=294MB headroom=2048MB; other containers: 
  16:28:18Z churn/k1000000-v32-ttl/valkey+activedefrag/rep1: available=6930MB estimated_need=294MB headroom=2048MB; other containers: 
  16:29:27Z churn/k1000000-v32-ttl/dragonfly/rep1: available=6936MB estimated_need=294MB headroom=2048MB; other containers: 
  16:30:26Z churn/k1000000-v32-ttl/dragonfly+defragment/rep1: available=6946MB estimated_need=294MB headroom=2048MB; other containers: 
  16:31:26Z churn/k1000000-vmixed-ttl/overkilldb-slab/rep1: available=6935MB estimated_need=483MB headroom=2048MB; other containers: 
  16:32:24Z churn/k1000000-vmixed-ttl/valkey/rep1: available=6935MB estimated_need=483MB headroom=2048MB; other containers: 
  16:33:23Z churn/k1000000-vmixed-ttl/valkey+activedefrag/rep1: available=6933MB estimated_need=483MB headroom=2048MB; other containers: 
  16:34:32Z churn/k1000000-vmixed-ttl/dragonfly/rep1: available=6933MB estimated_need=483MB headroom=2048MB; other containers: 
  16:35:32Z churn/k1000000-vmixed-ttl/dragonfly+defragment/rep1: available=6933MB estimated_need=483MB headroom=2048MB; other containers: 
  16:36:32Z churn/k1000000-v32-ttl/overkilldb-slab/rep2: available=6931MB estimated_need=294MB headroom=2048MB; other containers: 
  16:37:28Z churn/k1000000-v32-ttl/valkey/rep2: available=6934MB estimated_need=294MB headroom=2048MB; other containers: 
  16:38:37Z churn/k1000000-v32-ttl/valkey+activedefrag/rep2: available=6941MB estimated_need=294MB headroom=2048MB; other containers: 
  16:39:48Z churn/k1000000-v32-ttl/dragonfly/rep2: available=6937MB estimated_need=294MB headroom=2048MB; other containers: 
  16:40:49Z churn/k1000000-v32-ttl/dragonfly+defragment/rep2: available=6936MB estimated_need=294MB headroom=2048MB; other containers: 
  16:41:50Z churn/k1000000-vmixed-ttl/overkilldb-slab/rep2: available=6933MB estimated_need=483MB headroom=2048MB; other containers: 
  16:42:50Z churn/k1000000-vmixed-ttl/valkey/rep2: available=6938MB estimated_need=483MB headroom=2048MB; other containers: 
  16:43:49Z churn/k1000000-vmixed-ttl/valkey+activedefrag/rep2: available=6933MB estimated_need=483MB headroom=2048MB; other containers: 
  16:44:57Z churn/k1000000-vmixed-ttl/dragonfly/rep2: available=6940MB estimated_need=483MB headroom=2048MB; other containers: 
  16:45:59Z churn/k1000000-vmixed-ttl/dragonfly+defragment/rep2: available=6936MB estimated_need=483MB headroom=2048MB; other containers: 

== invocation rand-log-churn ==
run_id=rand-log-churn
date_utc=2026-12-21T16:50:48Z
targets: overkilldb
parts: churn (repeats=2)
source: 09ef185c0aebfd8ec1c0cae8383992df5875d9c2
server source last changed in: 09ef185c0aebfd8ec1c0cae8383992df5875d9c2
images:
  docker.dragonflydb.io/dragonflydb/dragonfly:v2.2.1 docker.dragonflydb.io/dragonflydb/dragonfly@sha256:5fb33b152ccf54d304e1914cb6b94e0a18f06a70140762f50ed51a63de49c858
  okbench-overkilldb:local sha256:def1f2bbe3072918989055f3862459b4fef9f7c7a6136453d76953dff411e1ed
  redislabs/memtier_benchmark:2.6.2 redislabs/memtier_benchmark@sha256:f7bf8bb665100443e5737a02cf0ce0566d731084aafd2fe76d5e3a38f3a95d7b
  valkey/valkey:9.2.2 valkey/valkey@sha256:1789cb9924bde095461d6d1f4543deefa5929aaff7808a86f4b8f0f275a60b91
server command lines and settings changed at run time:
  overkilldb: okbench-overkilldb:local ["overkilldb","--port","7383","--bind","127.0.0.1","--threads","2","--exact-queue-size"]
machine state at start:
  load_average=6.96 8.16 8.37
  docker_host_mem_available_mb=6933
  container okbench-client cpu=0.00% mem=264KiB / 7.667GiB
machine state at end:
  load_average=5.01 6.76 7.72
  docker_host_mem_available_mb=6931
  container okbench-client cpu=0.00% mem=404KiB / 7.667GiB
memory of the docker host before each cell:
  16:47:15Z churn/k1000000-v32-ttl/overkilldb/rep1: available=6930MB estimated_need=294MB headroom=2048MB; other containers: 
  16:48:08Z churn/k1000000-vmixed-ttl/overkilldb/rep1: available=6932MB estimated_need=483MB headroom=2048MB; other containers: 
  16:49:01Z churn/k1000000-v32-ttl/overkilldb/rep2: available=6932MB estimated_need=294MB headroom=2048MB; other containers: 
  16:49:53Z churn/k1000000-vmixed-ttl/overkilldb/rep2: available=6923MB estimated_need=483MB headroom=2048MB; other containers:
```
