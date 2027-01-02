**The reference**: `get` at pipeline 16 against a plain server on one core, 100,000 keys, 5 s, before every trio and at the end.

13 references: median 1966k ops/s, least 1891k, greatest 2050k; 0 more than 10% below the median. Marked trios: none.

| time | before the trio | ops/s | against the median | 1-minute load of the host |
|---|---|---:|---:|---:|
| 08:27:37 | 1t p1 r1 | 2050k | 1.04 | 3.56 |
| 08:32:00 | 1t p16 r1 | 1891k | 0.96 | 5.19 |
| 08:35:24 | 2t p1 r1 | 1998k | 1.02 | 5.41 |
| 08:39:55 | 2t p16 r1 | 1958k | 1.00 | 5.35 |
| 08:43:27 | 1t p1 r2 | 1966k | 1.00 | 5.25 |
| 08:47:45 | 1t p16 r2 | 1978k | 1.01 | 4.30 |
| 08:51:10 | 2t p1 r2 | 1980k | 1.01 | 5.58 |
| 08:55:48 | 2t p16 r2 | 1960k | 1.00 | 6.02 |
| 08:59:19 | 1t p1 r3 | 1980k | 1.01 | 5.49 |
| 09:03:43 | 1t p16 r3 | 1950k | 0.99 | 4.13 |
| 09:07:06 | 2t p1 r3 | 1921k | 0.98 | 3.58 |
| 09:11:40 | 2t p16 r3 | 1943k | 0.99 | 5.86 |
| 09:15:08 | after all | 2001k | 1.02 | 6.87 |

**1 thread per node, pipeline 1; nodes on cores of their own, load generator on cores 4-7**

| test | configuration | ops/s, median (min–max) | p50 ms | p99 ms | p99.9 ms | against A, per trio | against B0, per trio | leader CPU (cores) | followers CPU (cores) | load generator CPU | trios used | marked |
|---|---|---|---|---|---|---|---|---|---|---|---:|---:|
| get | A: plain server | 161k (150k–161k) | 0.58 (0.57–0.61) | 1.38 (1.26–1.46) | 4.83 (2.27–13) |  |  | 0.96 (0.95–0.97) |  | 40% (39–40) | 3 | 0 |
| get | B0: one replicated node | 158k (154k–160k) | 0.61 (0.58–0.62) | 1.34 (1.30–1.37) | 2.59 (2.40–3.20) | 0.99 (0.95–1.05) |  | 0.97 (0.97–0.97) |  | 39% (39–39) | 3 | 0 |
| get | C: three nodes | 123k (123k–127k) | 0.77 (0.75–0.78) | 1.70 (1.63–1.71) | 4.48 (3.47–6.50) | 0.79 (0.76–0.82) | 0.77 (0.77–0.83) | 0.88 (0.88–0.88) | 0.08 (0.08–0.09) | 32% (32–33) | 3 | 0 |
| set | A: plain server | 155k (154k–162k) | 0.61 (0.60–0.63) | 1.32 (1.27–1.35) | 2.61 (2.10–3.87) |  |  | 0.97 (0.97–0.97) |  | 40% (39–40) | 3 | 0 |
| set | B0: one replicated node | 45k (44k–48k) | 1.98 (1.98–2.06) | 5.28 (4.25–5.76) | 36 (8.38–51) | 0.29 (0.27–0.31) |  | 0.49 (0.47–0.49) |  | 13% (13–13) | 3 | 0 |
| set | C: three nodes | 29k (29k–29k) | 3.23 (3.21–3.26) | 8.51 (8.51–8.64) | 25 (23–27) | 0.18 (0.18–0.19) | 0.65 (0.59–0.67) | 0.56 (0.54–0.56) | 0.15 (0.14–0.16) | 11% (11–11) | 3 | 0 |
| mixed | A: plain server | 156k (155k–157k) | 0.61 (0.58–0.61) | 1.34 (1.31–1.50) | 3.20 (2.25–5.89) |  |  | 0.97 (0.96–0.97) |  | 40% (39–40) | 3 | 0 |
| mixed | B0: one replicated node | 73k (70k–74k) | 1.31 (1.29–1.38) | 2.88 (2.81–2.93) | 7.42 (6.72–12) | 0.47 (0.45–0.47) |  | 0.78 (0.77–0.80) |  | 22% (21–22) | 3 | 0 |
| mixed | C: three nodes | 52k (52k–52k) | 1.85 (1.82–1.85) | 3.84 (3.77–3.85) | 9.92 (9.21–26) | 0.34 (0.33–0.34) | 0.72 (0.71–0.75) | 0.82 (0.80–0.82) | 0.14 (0.13–0.15) | 17% (17–18) | 3 | 0 |

**1 thread per node, pipeline 16; nodes on cores of their own, load generator on cores 4-7**

| test | configuration | ops/s, median (min–max) | p50 ms | p99 ms | p99.9 ms | against A, per trio | against B0, per trio | leader CPU (cores) | followers CPU (cores) | load generator CPU | trios used | marked |
|---|---|---|---|---|---|---|---|---|---|---|---:|---:|
| get | A: plain server | 1776k (1722k–1798k) | 0.77 (0.76–0.80) | 1.83 (1.81–1.97) | 3.02 (2.62–3.63) |  |  | 0.97 (0.97–0.97) |  | 46% (45–46) | 3 | 0 |
| get | B0: one replicated node | 1526k (1523k–1530k) | 0.88 (0.87–0.90) | 2.21 (2.11–2.35) | 4.77 (3.90–5.86) | 0.86 (0.85–0.88) |  | 0.97 (0.97–0.97) |  | 40% (40–40) | 3 | 0 |
| get | C: three nodes | 1239k (1190k–1250k) | 1.22 (1.22–1.23) | 2.43 (2.25–2.54) | 7.52 (4.29–27) | 0.70 (0.67–0.72) | 0.81 (0.78–0.82) | 0.92 (0.92–0.93) | 0.08 (0.08–0.08) | 35% (35–36) | 3 | 0 |
| set | A: plain server | 1620k (1602k–1635k) | 0.82 (0.81–0.82) | 1.92 (1.90–1.94) | 2.94 (2.54–3.82) |  |  | 0.97 (0.97–0.98) |  | 47% (46–47) | 3 | 0 |
| set | B0: one replicated node | 491k (487k–556k) | 2.90 (2.64–2.96) | 8.45 (7.20–8.51) | 22 (14–37) | 0.30 (0.30–0.34) |  | 0.64 (0.64–0.65) |  | 17% (16–18) | 3 | 0 |
| set | C: three nodes | 315k (272k–325k) | 4.35 (4.22–4.70) | 14 (14–20) | 50 (30–102) | 0.20 (0.17–0.20) | 0.59 (0.55–0.65) | 0.59 (0.57–0.64) | 0.38 (0.34–0.42) | 13% (12–13) | 3 | 0 |
| mixed | A: plain server | 1769k (1732k–1773k) | 0.77 (0.73–0.81) | 1.84 (1.73–1.85) | 3.02 (2.48–3.13) |  |  | 0.97 (0.97–0.97) |  | 48% (48–48) | 3 | 0 |
| mixed | B0: one replicated node | 528k (513k–529k) | 2.90 (2.85–2.90) | 6.53 (5.79–8.19) | 18 (12–31) | 0.30 (0.30–0.30) |  | 0.61 (0.61–0.64) |  | 20% (20–20) | 3 | 0 |
| mixed | C: three nodes | 370k (346k–384k) | 4.08 (3.87–4.13) | 10 (9.60–15) | 22 (16–38) | 0.21 (0.20–0.22) | 0.70 (0.65–0.75) | 0.60 (0.52–0.60) | 0.20 (0.17–0.23) | 17% (17–18) | 3 | 0 |

**2 threads per node, pipeline 1; nodes on cores of their own, load generator on cores 6-7**

| test | configuration | ops/s, median (min–max) | p50 ms | p99 ms | p99.9 ms | against A, per trio | against B0, per trio | leader CPU (cores) | followers CPU (cores) | load generator CPU | trios used | marked |
|---|---|---|---|---|---|---|---|---|---|---|---:|---:|
| get | A: plain server | 233k (212k–233k) **client-bound** | 0.21 (0.21–0.21) | 0.41 (0.40–0.53) | 0.82 (0.77–4.38) |  |  | 1.46 (1.45–1.48) |  | 99% (95–99) | 3 | 0 |
| get | B0: one replicated node | 233k (228k–234k) **client-bound** | 0.21 (0.21–0.21) | 0.43 (0.41–0.46) | 1.04 (0.94–1.05) | client-bound |  | 1.54 (1.53–1.56) |  | 99% (99–99) | 3 | 0 |
| get | C: three nodes | 121k (120k–170k) **client-bound** | 0.41 (0.26–0.42) | 0.81 (0.78–0.87) | 2.16 (2.01–2.99) | client-bound | client-bound | 1.70 (1.66–1.72) | 0.47 (0.39–0.59) | 67% (64–85) | 3 | 0 |
| set | A: plain server | 228k (225k–229k) **client-bound** | 0.21 (0.21–0.21) | 0.45 (0.42–0.46) | 0.98 (0.87–1.05) |  |  | 1.47 (1.46–1.47) |  | 99% (99–99) | 3 | 0 |
| set | B0: one replicated node | 43k (43k–46k) | 1.05 (1.04–1.09) | 3.31 (2.90–3.46) | 8.57 (7.58–33) | client-bound |  | 0.85 (0.84–0.87) |  | 29% (29–30) | 3 | 0 |
| set | C: three nodes | 20k (18k–22k) | 2.38 (2.02–2.40) | 7.42 (7.01–11) | 27 (14–66) | client-bound | 0.47 (0.39–0.53) | 1.00 (0.82–1.01) | 0.41 (0.37–0.53) | 18% (16–23) | 3 | 0 |
| mixed | A: plain server | 234k (232k–234k) **client-bound** | 0.21 (0.21–0.21) | 0.40 (0.40–0.41) | 0.72 (0.62–0.73) |  |  | 1.47 (1.46–1.49) |  | 99% (99–99) | 3 | 0 |
| mixed | B0: one replicated node | 110k (109k–114k) | 0.39 (0.38–0.40) | 1.44 (1.35–1.51) | 3.13 (3.10–4.61) | client-bound |  | 1.33 (1.31–1.35) |  | 61% (60–63) | 3 | 0 |
| mixed | C: three nodes | 45k (44k–59k) | 0.97 (0.80–1.01) | 3.33 (2.24–3.63) | 11 (3.76–15) | client-bound | 0.40 (0.39–0.53) | 1.31 (1.18–1.34) | 0.42 (0.42–0.59) | 32% (31–42) | 3 | 0 |

**2 threads per node, pipeline 16; nodes on cores of their own, load generator on cores 6-7**

| test | configuration | ops/s, median (min–max) | p50 ms | p99 ms | p99.9 ms | against A, per trio | against B0, per trio | leader CPU (cores) | followers CPU (cores) | load generator CPU | trios used | marked |
|---|---|---|---|---|---|---|---|---|---|---|---:|---:|
| get | A: plain server | 2005k (1981k–2069k) **client-bound** | 0.39 (0.38–0.39) | 0.67 (0.65–0.76) | 2.06 (1.98–2.33) |  |  | 1.34 (1.34–1.39) |  | 96% (94–96) | 3 | 0 |
| get | B0: one replicated node | 1667k (1636k–1698k) **client-bound** | 0.47 (0.46–0.47) | 0.83 (0.77–1.20) | 1.94 (1.27–3.26) | client-bound |  | 1.58 (1.58–1.60) |  | 99% (98–99) | 3 | 0 |
| get | C: three nodes | 1085k (960k–1241k) **client-bound** | 0.71 (0.57–0.72) | 2.13 (1.33–3.15) | 6.11 (3.98–13) | client-bound | client-bound | 1.73 (1.68–1.76) | 0.42 (0.33–0.61) | 81% (79–90) | 3 | 0 |
| set | A: plain server | 1771k (1763k–1825k) **client-bound** | 0.44 (0.43–0.44) | 0.80 (0.76–0.87) | 1.82 (1.81–2.85) |  |  | 1.36 (1.31–1.37) |  | 95% (95–96) | 3 | 0 |
| set | B0: one replicated node | 270k (267k–292k) | 2.61 (2.51–2.61) | 9.47 (8.19–12) | 33 (20–57) | client-bound |  | 0.91 (0.90–0.98) |  | 36% (34–38) | 3 | 0 |
| set | C: three nodes | 158k (155k–160k) | 4.58 (4.58–4.61) | 14 (14–15) | 28 (28–42) | client-bound | 0.58 (0.54–0.59) | 0.93 (0.73–0.93) | 0.46 (0.41–0.52) | 22% (22–24) | 3 | 0 |
| mixed | A: plain server | 1917k (1821k–1976k) **client-bound** | 0.41 (0.40–0.41) | 0.70 (0.69–0.88) | 2.13 (1.96–7.74) |  |  | 1.31 (1.31–1.36) |  | 96% (92–97) | 3 | 0 |
| mixed | B0: one replicated node | 472k (420k–473k) | 1.60 (1.56–1.70) | 4.80 (4.25–6.97) | 19 (9.86–23) | client-bound |  | 0.98 (0.96–1.08) |  | 42% (38–46) | 3 | 0 |
| mixed | C: three nodes | 251k (241k–273k) | 2.94 (2.80–2.94) | 8.57 (7.07–12) | 25 (14–32) | client-bound | 0.57 (0.53–0.58) | 1.11 (1.00–1.20) | 0.46 (0.39–0.50) | 31% (28–32) | 3 | 0 |

**The log and the sync: a plain server (A, no log, answers from memory), one replicated node with `--wal-sync never` (the log is written, no write waits for a sync) and with `always`; 1 thread, load generator on cores 4-7**

7 references around these trios: median 2322k ops/s, least 2272k, greatest 2411k; against the median of the references above: 1.16 to 1.23.

| pipeline | test | configuration | ops/s, median (min–max) | p50 ms | p99 ms | p99.9 ms | against A, per trio | `always` against `never`, per trio | server CPU (cores) | load generator CPU | trios |
|---:|---|---|---|---|---|---|---|---|---|---|---:|
| 1 | set | A: plain server | 199k (194k–210k) | 0.49 (0.47–0.51) | 1.02 (0.92–1.04) | 1.29 (1.26–2.69) |  |  | 0.97 (0.97–0.98) | 51% (47–51) | 3 |
| 1 | set | B0: one replicated node, `never` | 166k (152k–180k) | 0.59 (0.54–0.61) | 1.09 (0.99–1.29) | 2.00 (1.81–13) | 0.79 (0.78–0.91) |  | 0.98 (0.96–0.98) | 43% (41–47) | 3 |
| 1 | set | B0: one replicated node, `always` | 53k (52k–55k) | 1.88 (1.78–1.88) | 3.01 (2.72–3.23) | 4.64 (4.61–5.79) | 0.27 (0.25–0.27) | 0.31 (0.30–0.35) | 0.39 (0.38–0.41) | 14% (14–15) | 3 |
| 1 | mixed | A: plain server | 200k (189k–206k) | 0.48 (0.48–0.51) | 1.00 (1.00–1.09) | 2.24 (1.50–6.88) |  |  | 0.97 (0.96–0.97) | 50% (48–50) | 3 |
| 1 | mixed | B0: one replicated node, `never` | 176k (162k–183k) | 0.55 (0.54–0.61) | 1.17 (1.02–1.33) | 3.28 (1.81–9.41) | 0.86 (0.85–0.92) |  | 0.97 (0.96–0.97) | 49% (45–50) | 3 |
| 1 | mixed | B0: one replicated node, `always` | 107k (97k–110k) | 0.88 (0.86–0.95) | 1.90 (1.81–2.13) | 4.51 (3.39–4.61) | 0.53 (0.51–0.53) | 0.60 (0.58–0.62) | 0.67 (0.66–0.67) | 30% (28–31) | 3 |
| 16 | set | A: plain server | 1890k (1824k–1916k) | 0.69 (0.68–0.72) | 1.53 (1.52–1.63) | 2.19 (2.04–2.35) |  |  | 0.98 (0.98–0.98) | 53% (51–53) | 3 |
| 16 | set | B0: one replicated node, `never` | 1064k (868k–1108k) | 1.36 (1.34–1.47) | 4.05 (3.79–7.74) | 14 (9.15–14) | 0.56 (0.48–0.58) |  | 0.97 (0.97–0.97) | 34% (29–38) | 3 |
| 16 | set | B0: one replicated node, `always` | 579k (571k–581k) | 2.53 (2.53–2.58) | 6.94 (6.08–7.10) | 19 (14–36) | 0.31 (0.30–0.32) | 0.54 (0.52–0.67) | 0.60 (0.59–0.60) | 19% (19–20) | 3 |
| 16 | mixed | A: plain server | 2048k (2004k–2097k) | 0.65 (0.61–0.65) | 1.44 (1.43–1.55) | 3.33 (2.88–4.74) |  |  | 0.97 (0.97–0.97) | 56% (54–56) | 3 |
| 16 | mixed | B0: one replicated node, `never` | 1243k (1180k–1273k) | 1.20 (1.15–1.30) | 2.78 (2.50–2.91) | 7.87 (6.30–12) | 0.59 (0.59–0.62) |  | 0.96 (0.96–0.97) | 39% (38–41) | 3 |
| 16 | mixed | B0: one replicated node, `always` | 611k (539k–631k) | 2.45 (2.43–2.51) | 5.02 (4.70–9.79) | 10 (10–24) | 0.30 (0.26–0.31) | 0.50 (0.43–0.52) | 0.51 (0.48–0.56) | 21% (20–23) | 3 |

**Failover: the leader killed (`docker kill`, SIGKILL) under a `set` load**

| runs | found a new leader | from the kill to the first write another node answers ms, median (min–max) | worst | between the last answered write before and that one ms, median (min–max) | worst |
|---:|---:|---|---:|---|---:|
| 20 | 20 | 1285 (1009–1846) | 1846 | 1222 (945–1783) | 1783 |

Every run, ms from the kill to the first answered write: 1009 1027 1084 1121 1177 1178 1182 1248 1262 1263 1308 1311 1416 1460 1461 1465 1650 1723 1736 1846

**Start of a node of three until `ready:1`**

2 threads per node, `--wal-sync always`, data in docker volumes; a full log takes 120000 writes of 1024 bytes, the node was stopped with 102000; 180000 writes while the node was down.

| case | page cache | starts | to `ready:1` s, median (min–max) | until a snapshot per shard is loaded s, median (min–max) | snapshots loaded |
|---|---|---|---|---|---|
| full log, no snapshot | cold | 5 | 0.25 (0.18–1.70) |  | 0 |
| full log, no snapshot | warm | 5 | 0.22 (0.20–0.25) |  | 0 |
| behind by a snapshot | warm | 5 | 1.31 (0.87–1.60) | 1.31 (0.88–1.57) | 2 |
