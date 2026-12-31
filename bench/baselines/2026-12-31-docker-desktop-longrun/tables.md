# Two-hour runs: tables

Output of `tables.py`. Buckets of 300 s; every figure of a bucket is the median of its per-second values.

## shardcoredb (`shardcoredb/`)

Load from 00:18:56 to 02:18:56 local time, 7,200 seconds, 2,148,832,067 requests.

### 5-minute medians

| minutes | from | ops/s | p50 ms | p99 ms | p99.9 ms | highest p99 ms | RSS MiB | used_memory MiB | keys | dead log MiB |
|---|---|---|---|---|---|---|---|---|---|---|
| 0-5 | 00:18:56 | 315,242 | 0.431 | 1.087 | 2.127 | 3.38 | 498.6 | 478.5 | 2,439,439 | 86.7 |
| 5-10 | 00:23:56 | 314,943 | 0.431 | 1.079 | 2.043 | 3.65 | 498.9 | 478.2 | 2,424,370 | 86.8 |
| 10-15 | 00:28:56 | 311,828 | 0.439 | 1.127 | 2.239 | 7.26 | 498.2 | 476.1 | 2,418,238 | 86.6 |
| 15-20 | 00:33:56 | 314,638 | 0.435 | 1.071 | 2.027 | 2.96 | 498.5 | 475.5 | 2,420,197 | 86.6 |
| 20-25 | 00:38:56 | 313,910 | 0.439 | 1.087 | 2.095 | 3.25 | 498.5 | 475.0 | 2,418,631 | 86.7 |
| 25-30 | 00:43:56 | 313,443 | 0.439 | 1.079 | 2.043 | 2.73 | 498.4 | 474.5 | 2,418,264 | 86.6 |
| 30-35 | 00:48:56 | 314,916 | 0.439 | 1.071 | 2.071 | 4.96 | 498.4 | 474.1 | 2,418,032 | 86.6 |
| 35-40 | 00:53:56 | 321,706 | 0.423 | 1.063 | 2.111 | 5.66 | 499.3 | 475.0 | 2,425,161 | 86.8 |
| 40-45 | 00:58:56 | 316,802 | 0.431 | 1.119 | 2.231 | 2.91 | 498.5 | 474.5 | 2,422,528 | 86.7 |
| 45-50 | 01:03:56 | 317,594 | 0.431 | 1.111 | 2.255 | 2.65 | 498.4 | 473.5 | 2,419,522 | 86.7 |
| 50-55 | 01:08:56 | 310,522 | 0.439 | 1.175 | 2.559 | 6.56 | 496.2 | 472.0 | 2,409,861 | 86.3 |
| 55-60 | 01:13:56 | 305,244 | 0.439 | 1.223 | 2.575 | 5.70 | 495.8 | 470.9 | 2,406,869 | 86.2 |
| 60-65 | 01:18:56 | 305,894 | 0.439 | 1.263 | 2.431 | 10.11 | 495.7 | 470.3 | 2,405,266 | 86.2 |
| 65-70 | 01:23:56 | 300,813 | 0.447 | 1.263 | 2.735 | 9.66 | 494.3 | 469.0 | 2,397,938 | 86.0 |
| 70-75 | 01:28:56 | 298,355 | 0.447 | 1.311 | 2.751 | 9.09 | 493.3 | 467.4 | 2,393,257 | 85.7 |
| 75-80 | 01:33:56 | 299,064 | 0.447 | 1.271 | 2.767 | 7.97 | 493.0 | 467.1 | 2,391,399 | 85.7 |
| 80-85 | 01:38:56 | 297,648 | 0.447 | 1.307 | 2.743 | 5.54 | 492.6 | 466.9 | 2,391,090 | 85.8 |
| 85-90 | 01:43:56 | 296,440 | 0.447 | 1.303 | 2.711 | 6.97 | 492.1 | 465.7 | 2,390,299 | 85.7 |
| 90-95 | 01:48:56 | 292,703 | 0.455 | 1.303 | 2.695 | 14.65 | 491.1 | 465.4 | 2,385,112 | 85.6 |
| 95-100 | 01:53:56 | 293,342 | 0.455 | 1.359 | 2.735 | 12.61 | 491.1 | 465.3 | 2,385,753 | 85.6 |
| 100-105 | 01:58:56 | 284,426 | 0.463 | 1.507 | 3.119 | 7.33 | 489.4 | 463.0 | 2,375,535 | 85.2 |
| 105-110 | 02:03:56 | 295,531 | 0.455 | 1.283 | 2.671 | 11.52 | 490.7 | 464.8 | 2,383,928 | 85.5 |
| 110-115 | 02:08:56 | 290,299 | 0.455 | 1.359 | 2.879 | 11.71 | 489.8 | 463.7 | 2,377,956 | 85.3 |
| 115-120 | 02:13:56 | 289,520 | 0.463 | 1.411 | 2.871 | 13.05 | 489.4 | 462.6 | 2,376,713 | 85.3 |

### First 30 minutes against the last 30 minutes

| median of | first 30 min | last 30 min | change |
|---|---|---|---|
| ops/s | 314,036 | 291,380 | -7.2% |
| p50 ms | 0.439 | 0.455 | +3.6% |
| p99 ms | 1.087 | 1.359 | +25.0% |
| p99.9 ms | 2.095 | 2.815 | +34.4% |
| RSS MiB | 498.5 | 490.5 | -1.6% |
| used_memory MiB | 476.1 | 464.0 | -2.5% |
| keys | 2,422,091 | 2,381,588 | -1.7% |
| dead log MiB | 86.7 | 85.4 | -1.4% |

Whole run: median 305,388 ops/s, lowest second 99,067, 1st percentile 199,542, highest 339,716; median p50 0.439 ms, p99 1.199 ms, p99.9 2.431 ms.

### Dips: seconds below 90% of the median of their 5 minutes

998 of 7,200 seconds, in 260 dips: 180 with the lowest second at 75% to 90% of the median, 73 at 50% to 75%, 7 below 50%. 87 dips are one second long.

| minutes | seconds below 90% | seconds below 75% | lowest second, ops/s | highest p99 ms | macOS load, median | macOS load, highest |
|---|---|---|---|---|---|---|
| 0-30 | 148 | 7 | 186,334 | 7.26 | 9.25 | 12.67 |
| 30-60 | 186 | 11 | 185,965 | 6.56 | 9.34 | 12.50 |
| 60-90 | 292 | 53 | 99,670 | 10.11 | 9.67 | 12.60 |
| 90-120 | 372 | 74 | 99,067 | 14.65 | 9.40 | 13.30 |

| at | span s | low seconds | lowest ops/s | of the median | highest p99 ms | highest p99.9 ms | host sample at | macOS load | VM load | VM pages swapped in / out since the sample before | other containers running | busiest host processes (% of a core) |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 00:18:59 | 29 | 7 | 249,380 | 79% | 2.59 | 18.30 | 00:19:19 | 7.26 | 3.55 | - | none | com.apple.Virtualization.VirtualMachine:615.2;mediaanalysisd:20.4;browser:16.2 |
| 00:19:49 | 1 | 1 | 265,948 | 84% | 1.51 | 15.94 | 00:20:19 | 9.03 | 4.75 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:639.2;browser:14.7;ReportCrash:3.7 |
| 00:20:27 | 9 | 2 | 240,300 | 76% | 3.38 | 16.13 | 00:20:19 | 9.03 | 4.75 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:639.2;browser:14.7;ReportCrash:3.7 |
| 00:21:29 | 6 | 2 | 258,976 | 82% | 2.32 | 16.77 | 00:21:20 | 9.24 | 5.04 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:618.3;browser:13.3;desktop application:9.2 |
| 00:21:59 | 8 | 3 | 278,813 | 88% | 2.17 | 12.29 | 00:22:20 | 9.28 | 5.73 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:623.3;browser:14.0;mds:8.4 |
| 00:22:20 | 1 | 1 | 264,466 | 84% | 1.55 | 12.99 | 00:22:20 | 9.28 | 5.73 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:623.3;browser:14.0;mds:8.4 |
| 00:22:45 | 1 | 1 | 260,392 | 83% | 2.53 | 6.14 | 00:22:20 | 9.28 | 5.73 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:623.3;browser:14.0;mds:8.4 |
| 00:23:00 | 11 | 3 | 236,358 | 75% | 3.13 | 17.79 | 00:23:20 | 9.95 | 5.68 | 2 / 0 | none | com.apple.Virtualization.VirtualMachine:615.1;browser:15.8;ReportCrash:3.8 |
| 00:23:43 | 1 | 1 | 247,248 | 78% | 1.85 | 15.55 | 00:23:20 | 9.95 | 5.68 | 2 / 0 | none | com.apple.Virtualization.VirtualMachine:615.1;browser:15.8;ReportCrash:3.8 |
| 00:24:00 | 1 | 1 | 238,653 | 76% | 1.77 | 15.42 | 00:24:21 | 8.25 | 5.80 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:646.5;browser:13.8;ReportCrash:5.1 |
| 00:24:27 | 1 | 1 | 223,704 | 71% | 2.38 | 16.64 | 00:24:21 | 8.25 | 5.80 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:646.5;browser:13.8;ReportCrash:5.1 |
| 00:25:15 | 1 | 1 | 265,537 | 84% | 2.10 | 3.73 | 00:25:21 | 9.42 | 5.89 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:637.0;browser:14.0;browser:8.1 |
| 00:25:34 | 8 | 2 | 217,791 | 69% | 2.98 | 25.47 | 00:25:21 | 9.42 | 5.89 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:637.0;browser:14.0;browser:8.1 |
| 00:26:00 | 1 | 1 | 222,438 | 71% | 3.34 | 8.38 | 00:26:21 | 9.47 | 5.50 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:626.5;browser:12.9;ReportCrash:8.5 |
| 00:26:25 | 7 | 3 | 272,714 | 87% | 2.16 | 16.19 | 00:26:21 | 9.47 | 5.50 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:626.5;browser:12.9;ReportCrash:8.5 |
| 00:26:45 | 5 | 2 | 237,496 | 75% | 3.65 | 18.18 | 00:26:21 | 9.47 | 5.50 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:626.5;browser:12.9;ReportCrash:8.5 |
| 00:27:00 | 1 | 1 | 259,533 | 82% | 1.92 | 3.15 | 00:27:22 | 9.20 | 5.67 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:626.2;mediaanalysisd:28.8;browser:15.1 |
| 00:27:26 | 9 | 3 | 261,015 | 83% | 2.17 | 9.98 | 00:27:22 | 9.20 | 5.67 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:626.2;mediaanalysisd:28.8;browser:15.1 |
| 00:28:00 | 1 | 1 | 279,320 | 89% | 1.97 | 5.05 | 00:28:22 | 9.45 | 6.10 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:631.0;browser:13.4;browser:4.2 |
| 00:28:13 | 33 | 5 | 247,360 | 79% | 2.90 | 23.81 | 00:28:22 | 9.45 | 6.10 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:631.0;browser:13.4;browser:4.2 |
| 00:28:59 | 16 | 4 | 270,544 | 87% | 1.85 | 20.09 | 00:29:22 | 9.25 | 5.33 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:637.7;browser:14.8;desktop application:2.2 |
| 00:29:38 | 6 | 2 | 265,733 | 85% | 1.86 | 7.13 | 00:29:22 | 9.25 | 5.33 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:637.7;browser:14.8;desktop application:2.2 |
| 00:29:57 | 8 | 4 | 255,216 | 82% | 2.10 | 16.13 | 00:30:23 | 9.58 | 5.53 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:639.6;browser:13.3;mediaanalysisd:6.8 |
| 00:30:27 | 5 | 2 | 263,898 | 85% | 2.62 | 9.54 | 00:30:23 | 9.58 | 5.53 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:639.6;browser:13.3;mediaanalysisd:6.8 |
| 00:30:42 | 19 | 5 | 238,273 | 76% | 2.93 | 11.97 | 00:30:23 | 9.58 | 5.53 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:639.6;browser:13.3;mediaanalysisd:6.8 |
| 00:31:13 | 1 | 1 | 277,881 | 89% | 1.54 | 7.10 | 00:31:23 | 9.94 | 5.58 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:619.1;browser:14.0;desktop application:1.9 |
| 00:31:26 | 2 | 2 | 263,419 | 84% | 2.22 | 7.90 | 00:31:23 | 9.94 | 5.58 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:619.1;browser:14.0;desktop application:1.9 |
| 00:31:38 | 6 | 2 | 272,422 | 87% | 1.56 | 12.80 | 00:31:23 | 9.94 | 5.58 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:619.1;browser:14.0;desktop application:1.9 |
| 00:32:04 | 1 | 1 | 277,632 | 89% | 2.01 | 15.62 | 00:32:24 | 9.89 | 5.14 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:523.5;browser:87.9;mediaanalysisd:27.6 |
| 00:32:23 | 6 | 3 | 239,134 | 77% | 2.93 | 20.61 | 00:32:24 | 9.89 | 5.14 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:523.5;browser:87.9;mediaanalysisd:27.6 |
| 00:32:59 | 2 | 2 | 248,304 | 80% | 2.90 | 10.62 | 00:33:24 | 9.93 | 4.95 | 2 / 0 | none | com.apple.Virtualization.VirtualMachine:642.8;browser:14.6;browser:8.8 |
| 00:33:18 | 20 | 5 | 186,334 | 60% | 7.26 | 20.86 | 00:33:24 | 9.93 | 4.95 | 2 / 0 | none | com.apple.Virtualization.VirtualMachine:642.8;browser:14.6;browser:8.8 |
| 00:33:56 | 20 | 5 | 266,335 | 85% | 2.06 | 21.50 | 00:34:24 | 8.79 | 5.72 | 2 / 0 | none | com.apple.Virtualization.VirtualMachine:637.2;browser:15.0;browser:8.9 |
| 00:34:27 | 9 | 2 | 220,031 | 70% | 2.38 | 11.01 | 00:34:24 | 8.79 | 5.72 | 2 / 0 | none | com.apple.Virtualization.VirtualMachine:637.2;browser:15.0;browser:8.9 |
| 00:34:59 | 2 | 2 | 248,304 | 79% | 2.64 | 11.26 | 00:35:25 | 8.57 | 5.86 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:600.1;browser:14.1;browser:5.8 |
| 00:35:24 | 1 | 1 | 280,913 | 89% | 1.57 | 3.26 | 00:35:25 | 8.57 | 5.86 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:600.1;browser:14.1;browser:5.8 |
| 00:35:49 | 1 | 1 | 240,612 | 76% | 2.14 | 12.73 | 00:35:25 | 8.57 | 5.86 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:600.1;browser:14.1;browser:5.8 |
| 00:36:00 | 1 | 1 | 279,209 | 89% | 1.71 | 3.82 | 00:36:25 | 7.86 | 5.89 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:655.7;browser:13.8;browser:6.5 |
| 00:36:25 | 1 | 1 | 277,620 | 88% | 1.68 | 4.80 | 00:36:25 | 7.86 | 5.89 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:655.7;browser:13.8;browser:6.5 |
| 00:36:39 | 1 | 1 | 272,093 | 86% | 1.36 | 11.97 | 00:36:25 | 7.86 | 5.89 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:655.7;browser:13.8;browser:6.5 |
| 00:37:00 | 1 | 1 | 242,227 | 77% | 2.96 | 10.24 | 00:37:25 | 8.83 | 6.31 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:620.4;browser:14.7;browser:4.6 |
| 00:37:27 | 14 | 4 | 258,968 | 82% | 1.97 | 12.16 | 00:37:25 | 8.83 | 6.31 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:620.4;browser:14.7;browser:4.6 |
| 00:37:59 | 2 | 2 | 256,402 | 81% | 2.13 | 14.21 | 00:38:26 | 8.25 | 5.97 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:643.9;browser:13.2;browser:8.6 |
| 00:38:15 | 6 | 2 | 259,861 | 83% | 1.90 | 21.89 | 00:38:26 | 8.25 | 5.97 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:643.9;browser:13.2;browser:8.6 |
| 00:38:34 | 1 | 1 | 282,121 | 90% | 1.53 | 8.32 | 00:38:26 | 8.25 | 5.97 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:643.9;browser:13.2;browser:8.6 |
| 00:39:00 | 15 | 3 | 266,976 | 85% | 1.70 | 12.35 | 00:39:26 | 8.97 | 6.09 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:632.8;browser:14.8;browser:5.9 |
| 00:39:50 | 11 | 2 | 253,070 | 81% | 1.77 | 13.63 | 00:39:26 | 8.97 | 6.09 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:632.8;browser:14.8;browser:5.9 |
| 00:40:15 | 8 | 2 | 260,929 | 83% | 1.99 | 8.77 | 00:40:26 | 11.74 | 6.01 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:623.7;mobileassetd:22.7;browser:13.6 |
| 00:40:34 | 1 | 1 | 268,896 | 86% | 2.02 | 6.97 | 00:40:26 | 11.74 | 6.01 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:623.7;mobileassetd:22.7;browser:13.6 |
| 00:40:45 | 16 | 4 | 240,732 | 77% | 3.25 | 17.66 | 00:40:26 | 11.74 | 6.01 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:623.7;mobileassetd:22.7;browser:13.6 |
| 00:41:19 | 1 | 1 | 276,260 | 88% | 1.74 | 4.70 | 00:41:27 | 12.67 | 5.46 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:645.1;browser:13.3;browser:5.3 |
| 00:41:30 | 1 | 1 | 272,766 | 87% | 1.56 | 3.84 | 00:41:27 | 12.67 | 5.46 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:645.1;browser:13.3;browser:5.3 |
| 00:41:41 | 1 | 1 | 265,970 | 85% | 1.83 | 12.99 | 00:41:27 | 12.67 | 5.46 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:645.1;browser:13.3;browser:5.3 |
| 00:42:00 | 1 | 1 | 255,646 | 81% | 1.85 | 9.92 | 00:42:27 | 11.48 | 5.66 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:621.8;browser:13.3;browser:7.5 |
| 00:42:19 | 1 | 1 | 279,621 | 89% | 1.41 | 8.64 | 00:42:27 | 11.48 | 5.66 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:621.8;browser:13.3;browser:7.5 |
| 00:42:31 | 5 | 4 | 254,939 | 81% | 2.05 | 8.10 | 00:42:27 | 11.48 | 5.66 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:621.8;browser:13.3;browser:7.5 |
| 00:43:00 | 1 | 1 | 258,067 | 82% | 2.06 | 6.46 | 00:43:27 | 9.94 | 5.46 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:634.6;browser:13.4;browser:4.2 |
| 00:43:15 | 8 | 2 | 279,700 | 89% | 1.61 | 19.58 | 00:43:27 | 9.94 | 5.46 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:634.6;browser:13.4;browser:4.2 |
| 00:43:34 | 2 | 2 | 274,742 | 88% | 1.86 | 8.19 | 00:43:27 | 9.94 | 5.46 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:634.6;browser:13.4;browser:4.2 |
| 00:44:00 | 1 | 1 | 258,490 | 82% | 2.14 | 6.14 | 00:44:28 | 8.57 | 5.13 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:621.4;browser:13.3;browser:4.0 |
| 00:44:12 | 1 | 1 | 255,682 | 82% | 2.73 | 17.02 | 00:44:28 | 8.57 | 5.13 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:621.4;browser:13.3;browser:4.0 |
| 00:44:30 | 1 | 1 | 272,336 | 87% | 1.91 | 4.74 | 00:44:28 | 8.57 | 5.13 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:621.4;browser:13.3;browser:4.0 |
| 00:44:45 | 1 | 1 | 264,191 | 84% | 1.89 | 8.06 | 00:44:28 | 8.57 | 5.13 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:621.4;browser:13.3;browser:4.0 |
| 00:45:00 | 3 | 2 | 253,932 | 81% | 1.74 | 18.05 | 00:45:28 | 9.05 | 5.81 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:588.4;browser:40.8;browser:8.3 |
| 00:45:22 | 9 | 3 | 270,581 | 86% | 1.74 | 5.18 | 00:45:28 | 9.05 | 5.81 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:588.4;browser:40.8;browser:8.3 |
| 00:45:52 | 9 | 2 | 268,089 | 86% | 1.90 | 14.65 | 00:45:28 | 9.05 | 5.81 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:588.4;browser:40.8;browser:8.3 |
| 00:46:15 | 1 | 1 | 264,698 | 84% | 1.84 | 6.56 | 00:46:28 | 9.03 | 5.44 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:623.8;browser:13.1;WindowServer:3.8 |
| 00:46:28 | 1 | 1 | 280,760 | 90% | 1.62 | 2.83 | 00:46:28 | 9.03 | 5.44 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:623.8;browser:13.1;WindowServer:3.8 |
| 00:46:43 | 1 | 1 | 273,353 | 87% | 1.66 | 13.89 | 00:46:28 | 9.03 | 5.44 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:623.8;browser:13.1;WindowServer:3.8 |
| 00:47:00 | 1 | 1 | 243,874 | 78% | 2.38 | 4.70 | 00:47:29 | 8.73 | 5.76 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:615.7;browser:14.3;browser:6.4 |
| 00:47:19 | 1 | 1 | 280,407 | 89% | 1.53 | 14.53 | 00:47:29 | 8.73 | 5.76 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:615.7;browser:14.3;browser:6.4 |
| 00:47:33 | 1 | 1 | 268,379 | 86% | 2.01 | 14.27 | 00:47:29 | 8.73 | 5.76 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:615.7;browser:14.3;browser:6.4 |
| 00:48:00 | 1 | 1 | 270,078 | 86% | 1.48 | 6.33 | 00:48:29 | 10.06 | 6.30 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:637.6;mediaanalysisd:28.5;browser:14.1 |
| 00:48:15 | 20 | 5 | 245,885 | 78% | 2.67 | 18.43 | 00:48:29 | 10.06 | 6.30 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:637.6;mediaanalysisd:28.5;browser:14.1 |
| 00:49:00 | 1 | 1 | 257,148 | 82% | 1.94 | 5.50 | 00:49:29 | 8.71 | 5.92 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:612.4;browser:16.2;browser:13.4 |
| 00:49:13 | 3 | 2 | 243,445 | 77% | 2.75 | 24.96 | 00:49:29 | 8.71 | 5.92 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:612.4;browser:16.2;browser:13.4 |
| 00:49:28 | 7 | 3 | 262,440 | 83% | 1.82 | 10.05 | 00:49:29 | 8.71 | 5.92 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:612.4;browser:16.2;browser:13.4 |
| 00:49:45 | 1 | 1 | 264,714 | 84% | 2.00 | 7.93 | 00:49:29 | 8.71 | 5.92 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:612.4;browser:16.2;browser:13.4 |
| 00:50:00 | 5 | 2 | 233,914 | 74% | 2.83 | 15.87 | 00:50:30 | 8.46 | 6.10 | 2 / 0 | none | com.apple.Virtualization.VirtualMachine:610.9;browser:14.5;mdworker_shared:12.7 |
| 00:50:24 | 11 | 2 | 211,580 | 67% | 4.96 | 16.77 | 00:50:30 | 8.46 | 6.10 | 2 / 0 | none | com.apple.Virtualization.VirtualMachine:610.9;browser:14.5;mdworker_shared:12.7 |
| 00:50:45 | 16 | 3 | 258,444 | 82% | 2.19 | 11.71 | 00:50:30 | 8.46 | 6.10 | 2 / 0 | none | com.apple.Virtualization.VirtualMachine:610.9;browser:14.5;mdworker_shared:12.7 |
| 00:51:27 | 1 | 1 | 261,853 | 83% | 2.05 | 11.39 | 00:51:30 | 8.91 | 5.17 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:629.8;browser:15.0;ReportCrash:6.2 |
| 00:51:44 | 1 | 1 | 268,642 | 85% | 1.41 | 22.02 | 00:51:30 | 8.91 | 5.17 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:629.8;browser:15.0;ReportCrash:6.2 |
| 00:52:00 | 5 | 2 | 245,944 | 78% | 2.21 | 7.97 | 00:52:30 | 8.71 | 5.31 | 3 / 0 | none | com.apple.Virtualization.VirtualMachine:537.2;browser:13.8;desktop application:9.6 |
| 00:52:30 | 5 | 2 | 236,680 | 75% | 2.65 | 18.43 | 00:52:30 | 8.71 | 5.31 | 3 / 0 | none | com.apple.Virtualization.VirtualMachine:537.2;browser:13.8;desktop application:9.6 |
| 00:52:45 | 24 | 5 | 259,352 | 82% | 2.22 | 8.26 | 00:52:30 | 8.71 | 5.31 | 3 / 0 | none | com.apple.Virtualization.VirtualMachine:537.2;browser:13.8;desktop application:9.6 |
| 00:53:25 | 6 | 3 | 246,963 | 78% | 2.27 | 12.48 | 00:53:31 | 9.09 | 5.38 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:611.0;browser:17.4;browser:14.5 |
| 00:53:59 | 2 | 2 | 283,805 | 88% | 1.75 | 10.18 | 00:53:31 | 9.09 | 5.38 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:611.0;browser:17.4;browser:14.5 |
| 00:54:11 | 5 | 2 | 249,136 | 77% | 2.54 | 14.78 | 00:54:31 | 8.22 | 5.61 | 2 / 0 | none | com.apple.Virtualization.VirtualMachine:597.2;desktop application:19.5;browser:14.4 |
| 00:54:30 | 2 | 2 | 267,918 | 83% | 2.16 | 8.57 | 00:54:31 | 8.22 | 5.61 | 2 / 0 | none | com.apple.Virtualization.VirtualMachine:597.2;desktop application:19.5;browser:14.4 |
| 00:55:00 | 6 | 2 | 267,636 | 83% | 1.65 | 17.15 | 00:54:31 | 8.22 | 5.61 | 2 / 0 | none | com.apple.Virtualization.VirtualMachine:597.2;desktop application:19.5;browser:14.4 |
| 00:55:28 | 9 | 2 | 242,995 | 76% | 2.37 | 10.43 | 00:55:31 | 8.31 | 5.57 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:636.1;browser:14.3;ReportCrash:4.4 |
| 00:55:49 | 12 | 3 | 239,879 | 75% | 3.31 | 12.35 | 00:55:31 | 8.31 | 5.57 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:636.1;browser:14.3;ReportCrash:4.4 |
| 00:56:14 | 6 | 2 | 265,751 | 83% | 1.92 | 13.18 | 00:56:32 | 9.31 | 5.93 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:606.9;browser:15.0;ReportCrash:7.0 |
| 00:56:31 | 1 | 1 | 276,044 | 86% | 1.70 | 6.37 | 00:56:32 | 9.31 | 5.93 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:606.9;browser:15.0;ReportCrash:7.0 |
| 00:56:46 | 1 | 1 | 261,135 | 81% | 1.54 | 20.86 | 00:56:32 | 9.31 | 5.93 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:606.9;browser:15.0;ReportCrash:7.0 |
| 00:57:00 | 1 | 1 | 279,540 | 87% | 1.66 | 2.48 | 00:56:32 | 9.31 | 5.93 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:606.9;browser:15.0;ReportCrash:7.0 |
| 00:57:15 | 1 | 1 | 273,836 | 85% | 1.94 | 7.78 | 00:57:32 | 9.76 | 5.65 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:647.2;browser:13.6;ReportCrash:9.4 |
| 00:57:27 | 10 | 4 | 270,338 | 84% | 1.74 | 9.21 | 00:57:32 | 9.76 | 5.65 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:647.2;browser:13.6;ReportCrash:9.4 |
| 00:58:00 | 1 | 1 | 215,842 | 67% | 5.66 | 18.82 | 00:57:32 | 9.76 | 5.65 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:647.2;browser:13.6;ReportCrash:9.4 |
| 00:58:11 | 1 | 1 | 263,628 | 82% | 2.40 | 4.99 | 00:58:32 | 9.36 | 5.59 | 2 / 0 | none | com.apple.Virtualization.VirtualMachine:630.4;browser:13.0;identityservicesd:6.3 |
| 00:58:26 | 1 | 1 | 283,729 | 88% | 2.01 | 9.41 | 00:58:32 | 9.36 | 5.59 | 2 / 0 | none | com.apple.Virtualization.VirtualMachine:630.4;browser:13.0;identityservicesd:6.3 |
| 00:58:40 | 6 | 4 | 262,774 | 82% | 2.42 | 8.16 | 00:58:32 | 9.36 | 5.59 | 2 / 0 | none | com.apple.Virtualization.VirtualMachine:630.4;browser:13.0;identityservicesd:6.3 |
| 00:59:04 | 3 | 2 | 274,284 | 87% | 1.83 | 8.70 | 00:59:33 | 12.34 | 5.31 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:629.1;browser:15.1;ReportCrash:3.8 |
| 00:59:24 | 2 | 2 | 245,505 | 77% | 2.29 | 17.92 | 00:59:33 | 12.34 | 5.31 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:629.1;browser:15.1;ReportCrash:3.8 |
| 00:59:43 | 1 | 1 | 277,218 | 88% | 1.67 | 8.89 | 00:59:33 | 12.34 | 5.31 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:629.1;browser:15.1;ReportCrash:3.8 |
| 01:00:00 | 3 | 2 | 256,863 | 81% | 2.29 | 11.26 | 00:59:33 | 12.34 | 5.31 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:629.1;browser:15.1;ReportCrash:3.8 |
| 01:00:50 | 11 | 5 | 244,724 | 77% | 2.91 | 17.66 | 01:00:33 | 12.14 | 5.50 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:605.0;browser:15.0;desktop application:7.4 |
| 01:01:47 | 1 | 1 | 271,881 | 86% | 1.77 | 7.39 | 01:01:34 | 12.50 | 6.20 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:617.8;mediaanalysisd:37.0;browser:13.0 |
| 01:02:00 | 1 | 1 | 271,982 | 86% | 1.95 | 3.26 | 01:01:34 | 12.50 | 6.20 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:617.8;mediaanalysisd:37.0;browser:13.0 |
| 01:02:26 | 1 | 1 | 259,111 | 82% | 2.29 | 10.75 | 01:02:34 | 9.93 | 5.69 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:613.4;browser:14.7;Docker Desktop:2.3 |
| 01:02:38 | 1 | 1 | 281,887 | 89% | 1.98 | 12.54 | 01:02:34 | 9.93 | 5.69 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:613.4;browser:14.7;Docker Desktop:2.3 |
| 01:03:00 | 1 | 1 | 282,419 | 89% | 1.50 | 2.43 | 01:02:34 | 9.93 | 5.69 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:613.4;browser:14.7;Docker Desktop:2.3 |
| 01:03:28 | 1 | 1 | 262,532 | 83% | 1.98 | 8.03 | 01:03:34 | 9.44 | 6.75 | 2 / 0 | none | com.apple.Virtualization.VirtualMachine:638.8;PerfPowerServices:37.4;browser:13.7 |
| 01:03:49 | 1 | 1 | 284,464 | 90% | 1.25 | 3.71 | 01:03:34 | 9.44 | 6.75 | 2 / 0 | none | com.apple.Virtualization.VirtualMachine:638.8;PerfPowerServices:37.4;browser:13.7 |
| 01:04:00 | 1 | 1 | 254,630 | 80% | 2.19 | 4.96 | 01:03:34 | 9.44 | 6.75 | 2 / 0 | none | com.apple.Virtualization.VirtualMachine:638.8;PerfPowerServices:37.4;browser:13.7 |
| 01:04:18 | 17 | 3 | 270,652 | 85% | 2.21 | 15.87 | 01:04:35 | 10.31 | 5.74 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:621.5;mediaanalysisd:20.4;browser:14.5 |
| 01:04:59 | 11 | 4 | 260,193 | 82% | 1.83 | 21.12 | 01:04:35 | 10.31 | 5.74 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:621.5;mediaanalysisd:20.4;browser:14.5 |
| 01:05:34 | 1 | 1 | 265,170 | 83% | 1.81 | 6.11 | 01:05:35 | 8.93 | 5.77 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:577.9;browser:14.4;desktop application:4.4 |
| 01:05:59 | 2 | 2 | 211,946 | 67% | 2.65 | 16.64 | 01:05:35 | 8.93 | 5.77 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:577.9;browser:14.4;desktop application:4.4 |
| 01:06:11 | 1 | 1 | 261,051 | 82% | 2.01 | 14.40 | 01:06:35 | 8.50 | 5.97 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:635.2;browser:13.5;browser:1.7 |
| 01:06:49 | 1 | 1 | 273,447 | 86% | 1.20 | 12.61 | 01:06:35 | 8.50 | 5.97 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:635.2;browser:13.5;browser:1.7 |
| 01:07:00 | 5 | 2 | 280,659 | 88% | 1.59 | 3.89 | 01:06:35 | 8.50 | 5.97 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:635.2;browser:13.5;browser:1.7 |
| 01:07:27 | 1 | 1 | 285,634 | 90% | 1.44 | 10.62 | 01:07:36 | 8.61 | 5.92 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:649.4;browser:13.8;browser:10.3 |
| 01:07:39 | 11 | 3 | 239,713 | 75% | 2.04 | 21.25 | 01:07:36 | 8.61 | 5.92 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:649.4;browser:13.8;browser:10.3 |
| 01:08:00 | 1 | 1 | 276,573 | 87% | 1.71 | 3.84 | 01:07:36 | 8.61 | 5.92 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:649.4;browser:13.8;browser:10.3 |
| 01:08:15 | 5 | 2 | 268,622 | 85% | 2.35 | 3.81 | 01:08:36 | 9.12 | 5.66 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:645.5;browser:13.7;desktop application:2.6 |
| 01:08:30 | 1 | 1 | 271,229 | 85% | 1.77 | 13.25 | 01:08:36 | 9.12 | 5.66 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:645.5;browser:13.7;desktop application:2.6 |
| 01:08:44 | 18 | 4 | 247,304 | 80% | 2.32 | 8.89 | 01:08:36 | 9.12 | 5.66 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:645.5;browser:13.7;desktop application:2.6 |
| 01:09:20 | 51 | 13 | 209,238 | 67% | 3.79 | 22.66 | 01:09:36 | 9.97 | 5.61 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:642.1;browser:13.8;desktop application:7.4 |
| 01:10:24 | 11 | 3 | 255,351 | 82% | 2.78 | 12.93 | 01:10:37 | 9.75 | 5.03 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:627.7;browser:13.1;browser:2.1 |
| 01:10:45 | 19 | 5 | 233,188 | 75% | 3.04 | 17.41 | 01:10:37 | 9.75 | 5.03 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:627.7;browser:13.1;browser:2.1 |
| 01:11:15 | 21 | 5 | 242,018 | 78% | 2.88 | 11.97 | 01:11:37 | 9.61 | 5.78 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:650.4;IntelligencePlatformComputeService:37.9;browser:14.4 |
| 01:11:49 | 12 | 4 | 253,833 | 82% | 2.33 | 10.81 | 01:11:37 | 9.61 | 5.78 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:650.4;IntelligencePlatformComputeService:37.9;browser:14.4 |
| 01:12:14 | 31 | 6 | 207,387 | 67% | 6.56 | 41.22 | 01:12:37 | 9.79 | 5.37 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:651.5;browser:14.7;browser:1.9 |
| 01:13:00 | 5 | 3 | 253,618 | 82% | 2.77 | 10.24 | 01:12:37 | 9.79 | 5.37 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:651.5;browser:14.7;browser:1.9 |
| 01:13:15 | 2 | 2 | 246,304 | 79% | 2.65 | 19.45 | 01:13:38 | 9.48 | 5.32 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:635.2;browser:14.6;ReportCrash:2.8 |
| 01:13:30 | 31 | 7 | 185,965 | 61% | 5.70 | 27.52 | 01:13:38 | 9.48 | 5.32 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:635.2;browser:14.6;ReportCrash:2.8 |
| 01:14:19 | 7 | 2 | 234,537 | 77% | 2.83 | 7.78 | 01:14:38 | 8.30 | 6.34 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:637.3;browser:14.6;ReportCrash:3.1 |
| 01:14:37 | 9 | 2 | 213,603 | 70% | 5.05 | 16.51 | 01:14:38 | 8.30 | 6.34 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:637.3;browser:14.6;ReportCrash:3.1 |
| 01:15:00 | 1 | 1 | 251,949 | 83% | 2.02 | 4.19 | 01:14:38 | 8.30 | 6.34 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:637.3;browser:14.6;ReportCrash:3.1 |
| 01:15:12 | 1 | 1 | 247,335 | 81% | 2.08 | 18.18 | 01:15:38 | 9.61 | 6.18 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:652.5;browser:14.4;ReportCrash:3.1 |
| 01:15:34 | 16 | 4 | 258,908 | 85% | 1.86 | 12.22 | 01:15:38 | 9.61 | 6.18 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:652.5;browser:14.4;ReportCrash:3.1 |
| 01:16:02 | 1 | 1 | 238,854 | 78% | 2.11 | 24.32 | 01:15:38 | 9.61 | 6.18 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:652.5;browser:14.4;ReportCrash:3.1 |
| 01:16:20 | 1 | 1 | 267,924 | 88% | 1.85 | 3.65 | 01:16:39 | 8.88 | 5.95 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:636.2;mediaanalysisd:23.5;browser:13.9 |
| 01:16:46 | 15 | 3 | 247,255 | 81% | 2.54 | 19.45 | 01:16:39 | 8.88 | 5.95 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:636.2;mediaanalysisd:23.5;browser:13.9 |
| 01:17:20 | 1 | 1 | 272,657 | 89% | 1.60 | 2.43 | 01:17:39 | 9.26 | 6.12 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:646.7;browser:14.0;ReportCrash:4.5 |
| 01:17:37 | 24 | 13 | 221,668 | 73% | 3.29 | 24.06 | 01:17:39 | 9.26 | 6.12 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:646.7;browser:14.0;ReportCrash:4.5 |
| 01:18:33 | 17 | 5 | 242,172 | 79% | 2.46 | 14.14 | 01:18:39 | 10.42 | 5.84 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:632.5;browser:15.0;ReportCrash:3.8 |
| 01:19:00 | 1 | 1 | 242,247 | 79% | 2.13 | 4.22 | 01:18:39 | 10.42 | 5.84 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:632.5;browser:15.0;ReportCrash:3.8 |
| 01:19:23 | 8 | 3 | 247,591 | 81% | 2.42 | 19.84 | 01:19:40 | 9.47 | 5.75 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:649.2;mediaanalysisd:19.3;browser:14.9 |
| 01:19:49 | 12 | 4 | 248,363 | 81% | 2.59 | 11.84 | 01:19:40 | 9.47 | 5.75 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:649.2;mediaanalysisd:19.3;browser:14.9 |
| 01:20:14 | 1 | 1 | 99,670 | 33% | 10.11 | 67.07 | 01:20:40 | 10.12 | 6.10 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:567.3;mediaanalysisd:20.3;browser:14.6 |
| 01:20:32 | 33 | 6 | 193,845 | 63% | 4.96 | 26.62 | 01:20:40 | 10.12 | 6.10 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:567.3;mediaanalysisd:20.3;browser:14.6 |
| 01:21:34 | 2 | 2 | 259,965 | 85% | 2.37 | 13.82 | 01:21:40 | 11.04 | 5.89 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:560.4;mediaanalysisd:22.3;browser:16.5 |
| 01:21:49 | 18 | 5 | 234,868 | 77% | 2.73 | 40.45 | 01:21:40 | 11.04 | 5.89 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:560.4;mediaanalysisd:22.3;browser:16.5 |
| 01:22:44 | 1 | 1 | 246,071 | 80% | 2.22 | 12.80 | 01:22:41 | 9.66 | 5.10 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:626.5;mediaanalysisd:26.3;ReportCrash:14.8 |
| 01:22:56 | 74 | 18 | 196,512 | 64% | 4.35 | 32.64 | 01:22:41 | 9.66 | 5.10 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:626.5;mediaanalysisd:26.3;ReportCrash:14.8 |
| 01:24:24 | 37 | 9 | 144,047 | 48% | 9.66 | 38.14 | 01:24:41 | 10.67 | 5.58 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:640.0;browser:14.2;ReportCrash:5.0 |
| 01:25:14 | 6 | 3 | 188,913 | 63% | 6.75 | 29.31 | 01:25:42 | 10.95 | 5.91 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:592.0;browser:31.8;ReportCrash:3.9 |
| 01:25:44 | 1 | 1 | 268,882 | 89% | 1.50 | 10.05 | 01:25:42 | 10.95 | 5.91 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:592.0;browser:31.8;ReportCrash:3.9 |
| 01:25:55 | 30 | 7 | 232,249 | 77% | 2.32 | 28.80 | 01:25:42 | 10.95 | 5.91 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:592.0;browser:31.8;ReportCrash:3.9 |
| 01:26:45 | 1 | 1 | 259,281 | 86% | 1.85 | 8.32 | 01:26:42 | 10.67 | 5.66 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:618.0;browser:15.0;desktop application:2.1 |
| 01:26:56 | 5 | 2 | 179,719 | 60% | 7.97 | 21.12 | 01:26:42 | 10.67 | 5.66 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:618.0;browser:15.0;desktop application:2.1 |
| 01:27:36 | 14 | 5 | 225,286 | 75% | 3.20 | 17.66 | 01:27:42 | 8.85 | 5.86 | 2 / 0 | none | com.apple.Virtualization.VirtualMachine:618.4;browser:13.1;desktop application:4.0 |
| 01:28:00 | 49 | 11 | 193,589 | 64% | 4.93 | 19.84 | 01:27:42 | 8.85 | 5.86 | 2 / 0 | none | com.apple.Virtualization.VirtualMachine:618.4;browser:13.1;desktop application:4.0 |
| 01:28:59 | 47 | 9 | 244,284 | 82% | 2.51 | 18.94 | 01:28:43 | 11.85 | 5.93 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:605.3;mediaanalysisd:40.4;browser:13.7 |
| 01:29:58 | 22 | 9 | 178,225 | 60% | 6.37 | 38.40 | 01:29:43 | 9.68 | 5.78 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:645.2;browser:12.7;browser:1.8 |
| 01:30:36 | 10 | 3 | 232,394 | 78% | 2.83 | 12.41 | 01:30:43 | 12.36 | 5.83 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:635.6;browser:14.8;desktop application:2.9 |
| 01:31:00 | 8 | 2 | 189,851 | 64% | 6.21 | 17.15 | 01:30:43 | 12.36 | 5.83 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:635.6;browser:14.8;desktop application:2.9 |
| 01:31:33 | 2 | 2 | 187,040 | 63% | 2.75 | 22.91 | 01:31:44 | 10.04 | 6.07 | 3 / 0 | none | com.apple.Virtualization.VirtualMachine:652.9;mediaanalysisd:36.0;browser:14.4 |
| 01:31:45 | 31 | 10 | 161,347 | 54% | 9.09 | 63.23 | 01:31:44 | 10.04 | 6.07 | 3 / 0 | none | com.apple.Virtualization.VirtualMachine:652.9;mediaanalysisd:36.0;browser:14.4 |
| 01:32:26 | 35 | 9 | 224,817 | 75% | 3.52 | 17.15 | 01:32:44 | 10.04 | 5.57 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:610.6;browser:13.8;desktop application:4.1 |
| 01:33:16 | 1 | 1 | 262,493 | 88% | 2.11 | 5.15 | 01:33:44 | 8.40 | 5.46 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:476.1;browser:71.3;browser:50.1 |
| 01:33:28 | 1 | 1 | 260,935 | 87% | 1.94 | 4.01 | 01:33:44 | 8.40 | 5.46 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:476.1;browser:71.3;browser:50.1 |
| 01:33:43 | 18 | 7 | 176,254 | 59% | 7.68 | 26.37 | 01:33:44 | 8.40 | 5.46 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:476.1;browser:71.3;browser:50.1 |
| 01:34:13 | 3 | 2 | 231,613 | 77% | 3.15 | 7.17 | 01:33:44 | 8.40 | 5.46 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:476.1;browser:71.3;browser:50.1 |
| 01:34:27 | 63 | 17 | 164,288 | 55% | 7.97 | 44.29 | 01:34:45 | 9.76 | 6.20 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:583.5;mediaanalysisd:27.6;browser:14.2 |
| 01:35:44 | 32 | 9 | 192,472 | 64% | 6.85 | 30.59 | 01:35:45 | 8.65 | 6.07 | 2 / 0 | none | com.apple.Virtualization.VirtualMachine:595.8;browser:12.6;browser:4.1 |
| 01:36:45 | 35 | 10 | 180,211 | 60% | 5.89 | 26.50 | 01:36:46 | 8.48 | 5.41 | 2 / 0 | none | com.apple.Virtualization.VirtualMachine:550.1;com.docker.backend:19.1;browser:17.0 |
| 01:37:30 | 61 | 16 | 143,829 | 48% | 6.05 | 37.89 | 01:37:46 | 9.80 | 5.39 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:597.4;browser:14.0;browser:2.6 |
| 01:38:44 | 3 | 3 | 177,350 | 59% | 4.08 | 41.47 | 01:38:46 | 12.60 | 5.20 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:482.4;browser:52.9;com.docker.backend:21.3 |
| 01:38:57 | 18 | 4 | 228,930 | 77% | 2.56 | 22.14 | 01:38:46 | 12.60 | 5.20 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:482.4;browser:52.9;com.docker.backend:21.3 |
| 01:39:30 | 31 | 6 | 205,421 | 69% | 5.54 | 34.56 | 01:39:47 | 10.81 | 5.60 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:628.6;browser:13.8;browser:1.9 |
| 01:40:12 | 15 | 5 | 258,381 | 87% | 2.16 | 13.57 | 01:39:47 | 10.81 | 5.60 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:628.6;browser:13.8;browser:1.9 |
| 01:40:41 | 7 | 2 | 249,665 | 84% | 2.45 | 12.67 | 01:40:47 | 9.42 | 6.05 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:570.0;com.docker.backend:29.4;browser:15.1 |
| 01:40:59 | 21 | 7 | 210,649 | 71% | 3.82 | 24.06 | 01:40:47 | 9.42 | 6.05 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:570.0;com.docker.backend:29.4;browser:15.1 |
| 01:41:30 | 1 | 1 | 264,978 | 89% | 1.98 | 4.61 | 01:41:48 | 9.43 | 5.79 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:640.7;browser:14.0;desktop application:3.2 |
| 01:41:44 | 1 | 1 | 253,968 | 85% | 2.14 | 11.97 | 01:41:48 | 9.43 | 5.79 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:640.7;browser:14.0;desktop application:3.2 |
| 01:41:55 | 25 | 8 | 229,334 | 77% | 2.70 | 21.63 | 01:41:48 | 9.43 | 5.79 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:640.7;browser:14.0;desktop application:3.2 |
| 01:42:33 | 2 | 2 | 220,751 | 74% | 3.76 | 10.56 | 01:42:48 | 9.29 | 6.28 | 6 / 0 | none | com.apple.Virtualization.VirtualMachine:579.5;browser:14.0;com.docker.backend:8.6 |
| 01:42:47 | 16 | 6 | 208,613 | 70% | 3.97 | 18.43 | 01:42:48 | 9.29 | 6.28 | 6 / 0 | none | com.apple.Virtualization.VirtualMachine:579.5;browser:14.0;com.docker.backend:8.6 |
| 01:43:19 | 1 | 1 | 240,066 | 81% | 2.22 | 7.81 | 01:43:48 | 8.85 | 6.54 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:455.4;browser:75.0;browser:16.7 |
| 01:43:43 | 7 | 5 | 217,035 | 73% | 3.98 | 18.56 | 01:43:48 | 8.85 | 6.54 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:455.4;browser:75.0;browser:16.7 |
| 01:44:00 | 26 | 6 | 206,419 | 70% | 3.81 | 11.07 | 01:43:48 | 8.85 | 6.54 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:455.4;browser:75.0;browser:16.7 |
| 01:44:38 | 11 | 3 | 221,417 | 75% | 3.26 | 21.12 | 01:44:49 | 9.10 | 5.46 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:516.3;com.docker.backend:34.5;browser:16.9 |
| 01:44:59 | 63 | 15 | 191,705 | 65% | 6.85 | 54.02 | 01:44:49 | 9.10 | 5.46 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:516.3;com.docker.backend:34.5;browser:16.9 |
| 01:46:15 | 5 | 4 | 209,227 | 71% | 3.02 | 34.81 | 01:45:49 | 9.24 | 5.01 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:638.1;browser:14.1;browser:3.3 |
| 01:46:45 | 34 | 10 | 188,731 | 64% | 5.44 | 43.77 | 01:46:49 | 7.48 | 5.82 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:571.6;com.docker.backend:48.0;browser:15.2 |
| 01:47:34 | 27 | 9 | 169,379 | 57% | 6.97 | 39.94 | 01:47:50 | 8.30 | 5.45 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:469.8;mediaanalysisd:21.2;browser:17.2 |
| 01:48:14 | 17 | 5 | 174,249 | 59% | 5.18 | 15.62 | 01:47:50 | 8.30 | 5.45 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:469.8;mediaanalysisd:21.2;browser:17.2 |
| 01:48:45 | 5 | 2 | 224,547 | 76% | 2.21 | 14.53 | 01:48:50 | 8.17 | 5.48 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:532.4;browser:66.4;com.docker.backend:22.1 |
| 01:49:00 | 1 | 1 | 206,939 | 71% | 4.01 | 17.66 | 01:48:50 | 8.17 | 5.48 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:532.4;browser:66.4;com.docker.backend:22.1 |
| 01:49:14 | 6 | 3 | 178,513 | 61% | 5.98 | 25.21 | 01:48:50 | 8.17 | 5.48 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:532.4;browser:66.4;com.docker.backend:22.1 |
| 01:49:39 | 22 | 7 | 206,898 | 71% | 4.64 | 24.83 | 01:49:51 | 7.66 | 5.19 | 2 / 0 | none | com.apple.Virtualization.VirtualMachine:616.0;browser:13.4;browser:3.6 |
| 01:50:15 | 5 | 4 | 244,412 | 84% | 2.45 | 9.15 | 01:49:51 | 7.66 | 5.19 | 2 / 0 | none | com.apple.Virtualization.VirtualMachine:616.0;browser:13.4;browser:3.6 |
| 01:50:30 | 5 | 2 | 222,881 | 76% | 1.94 | 20.35 | 01:50:51 | 9.44 | 5.42 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:647.8;browser:13.7;com.docker.backend:2.6 |
| 01:50:45 | 1 | 1 | 255,820 | 87% | 1.98 | 7.97 | 01:50:51 | 9.44 | 5.42 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:647.8;browser:13.7;com.docker.backend:2.6 |
| 01:51:00 | 1 | 1 | 232,110 | 79% | 2.61 | 6.01 | 01:50:51 | 9.44 | 5.42 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:647.8;browser:13.7;com.docker.backend:2.6 |
| 01:51:11 | 10 | 3 | 224,133 | 77% | 3.10 | 28.67 | 01:50:51 | 9.44 | 5.42 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:647.8;browser:13.7;com.docker.backend:2.6 |
| 01:51:33 | 2 | 2 | 99,067 | 34% | 14.65 | 40.70 | 01:51:51 | 8.25 | 5.88 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:620.1;browser:38.2;browser:15.6 |
| 01:51:48 | 2 | 2 | 191,268 | 65% | 5.31 | 15.62 | 01:51:51 | 8.25 | 5.88 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:620.1;browser:38.2;browser:15.6 |
| 01:52:00 | 65 | 15 | 189,399 | 65% | 4.83 | 28.67 | 01:51:51 | 8.25 | 5.88 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:620.1;browser:38.2;browser:15.6 |
| 01:53:19 | 15 | 5 | 226,440 | 77% | 3.21 | 13.18 | 01:52:52 | 9.04 | 5.76 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:603.5;browser:16.6;browser:2.8 |
| 01:53:44 | 36 | 10 | 225,115 | 77% | 3.87 | 12.54 | 01:53:52 | 8.55 | 5.32 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:554.9;browser:77.7;browser:15.1 |
| 01:54:34 | 19 | 6 | 227,546 | 78% | 2.72 | 20.22 | 01:54:52 | 8.80 | 5.51 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:597.0;mediaanalysisd:33.6;browser:14.0 |
| 01:55:04 | 1 | 1 | 254,453 | 87% | 1.57 | 5.57 | 01:54:52 | 8.80 | 5.51 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:597.0;mediaanalysisd:33.6;browser:14.0 |
| 01:55:19 | 1 | 1 | 261,089 | 89% | 1.85 | 6.24 | 01:54:52 | 8.80 | 5.51 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:597.0;mediaanalysisd:33.6;browser:14.0 |
| 01:55:30 | 21 | 7 | 182,525 | 62% | 5.82 | 19.84 | 01:55:53 | 8.13 | 5.81 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:617.3;browser:15.2;desktop application:4.6 |
| 01:56:03 | 2 | 2 | 235,409 | 80% | 2.17 | 9.66 | 01:55:53 | 8.13 | 5.81 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:617.3;browser:15.2;desktop application:4.6 |
| 01:56:18 | 5 | 4 | 233,396 | 80% | 2.72 | 24.32 | 01:55:53 | 8.13 | 5.81 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:617.3;browser:15.2;desktop application:4.6 |
| 01:56:33 | 2 | 2 | 231,079 | 79% | 2.45 | 14.59 | 01:56:53 | 9.06 | 5.21 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:631.6;browser:14.0;launchd:5.9 |
| 01:56:49 | 46 | 14 | 204,524 | 70% | 3.60 | 25.73 | 01:56:53 | 9.06 | 5.21 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:631.6;browser:14.0;launchd:5.9 |
| 01:57:45 | 19 | 6 | 190,144 | 65% | 5.70 | 29.18 | 01:57:53 | 9.18 | 5.73 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:613.2;browser:14.8;desktop application:3.4 |
| 01:58:15 | 5 | 3 | 224,148 | 76% | 2.46 | 9.54 | 01:57:53 | 9.18 | 5.73 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:613.2;browser:14.8;desktop application:3.4 |
| 01:58:34 | 1 | 1 | 234,744 | 80% | 2.22 | 8.64 | 01:58:54 | 9.63 | 5.52 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:405.4;browser:101.0;browser:18.9 |
| 01:58:45 | 35 | 15 | 123,914 | 42% | 12.61 | 35.84 | 01:58:54 | 9.63 | 5.52 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:405.4;browser:101.0;browser:18.9 |
| 01:59:34 | 46 | 13 | 158,256 | 56% | 7.33 | 25.98 | 01:59:55 | 11.93 | 5.56 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:518.0;browser:15.4;desktop application:10.5 |
| 02:00:33 | 2 | 2 | 172,907 | 61% | 3.42 | 23.30 | 02:00:55 | 11.83 | 5.84 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:607.3;browser:14.1;ReportCrash:6.6 |
| 02:00:48 | 47 | 10 | 218,430 | 77% | 3.12 | 14.34 | 02:00:55 | 11.83 | 5.84 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:607.3;browser:14.1;ReportCrash:6.6 |
| 02:01:49 | 46 | 11 | 190,282 | 67% | 5.02 | 54.78 | 02:01:55 | 8.93 | 5.79 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:652.8;browser:14.3;ReportCrash:4.8 |
| 02:02:45 | 79 | 26 | 169,233 | 57% | 6.43 | 41.22 | 02:02:56 | 13.07 | 5.71 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:603.4;mds:35.4;browser:15.6 |
| 02:04:18 | 2 | 2 | 252,509 | 85% | 2.02 | 10.24 | 02:03:56 | 12.08 | 5.34 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:589.6;browser:30.8;browser:14.7 |
| 02:04:34 | 1 | 1 | 242,382 | 82% | 2.67 | 11.39 | 02:04:56 | 9.40 | 5.35 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:590.6;browser:16.1;ReportCrash:4.2 |
| 02:04:45 | 20 | 5 | 165,017 | 56% | 7.26 | 43.52 | 02:04:56 | 9.40 | 5.35 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:590.6;browser:16.1;ReportCrash:4.2 |
| 02:05:18 | 2 | 2 | 244,652 | 83% | 2.43 | 7.42 | 02:04:56 | 9.40 | 5.35 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:590.6;browser:16.1;ReportCrash:4.2 |
| 02:05:34 | 3 | 3 | 252,542 | 85% | 2.11 | 4.96 | 02:05:57 | 10.30 | 5.15 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:497.6;desktop application:31.3;browser:16.9 |
| 02:05:48 | 17 | 5 | 188,718 | 64% | 5.70 | 14.08 | 02:05:57 | 10.30 | 5.15 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:497.6;desktop application:31.3;browser:16.9 |
| 02:06:15 | 34 | 8 | 195,271 | 66% | 5.28 | 19.45 | 02:05:57 | 10.30 | 5.15 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:497.6;desktop application:31.3;browser:16.9 |
| 02:06:59 | 6 | 4 | 117,156 | 40% | 11.52 | 31.87 | 02:06:57 | 9.11 | 5.66 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:602.9;browser:14.8;ReportCrash:4.0 |
| 02:07:15 | 5 | 4 | 247,415 | 84% | 1.84 | 19.71 | 02:06:57 | 9.11 | 5.66 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:602.9;browser:14.8;ReportCrash:4.0 |
| 02:07:34 | 1 | 1 | 196,575 | 67% | 4.83 | 14.46 | 02:07:57 | 8.26 | 6.08 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:612.2;browser:13.7;ReportCrash:5.4 |
| 02:07:45 | 77 | 22 | 181,158 | 62% | 7.04 | 22.02 | 02:07:57 | 8.26 | 6.08 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:612.2;browser:13.7;ReportCrash:5.4 |
| 02:09:15 | 20 | 6 | 221,996 | 76% | 3.87 | 17.92 | 02:08:58 | 8.97 | 5.65 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:587.4;mds_stores:25.4;browser:24.3 |
| 02:09:45 | 20 | 9 | 203,377 | 70% | 3.85 | 60.93 | 02:09:58 | 10.16 | 5.09 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:501.6;browser:91.1;mds_stores:19.3 |
| 02:10:18 | 2 | 2 | 215,473 | 74% | 4.61 | 14.08 | 02:09:58 | 10.16 | 5.09 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:501.6;browser:91.1;mds_stores:19.3 |
| 02:10:34 | 4 | 2 | 219,650 | 76% | 3.39 | 14.91 | 02:10:59 | 9.61 | 5.80 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:601.1;mediaanalysisd:24.9;browser:15.7 |
| 02:10:48 | 17 | 11 | 150,863 | 52% | 11.71 | 25.21 | 02:10:59 | 9.61 | 5.80 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:601.1;mediaanalysisd:24.9;browser:15.7 |
| 02:11:15 | 9 | 4 | 182,526 | 63% | 5.76 | 17.15 | 02:10:59 | 9.61 | 5.80 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:601.1;mediaanalysisd:24.9;browser:15.7 |
| 02:11:34 | 1 | 1 | 215,452 | 74% | 4.29 | 20.99 | 02:11:59 | 9.40 | 5.88 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:623.7;browser:15.0;trustd:4.0 |
| 02:11:45 | 20 | 7 | 206,261 | 71% | 3.31 | 22.14 | 02:11:59 | 9.40 | 5.88 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:623.7;browser:15.0;trustd:4.0 |
| 02:12:18 | 47 | 14 | 165,784 | 57% | 7.04 | 41.98 | 02:11:59 | 9.40 | 5.88 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:623.7;browser:15.0;trustd:4.0 |
| 02:13:19 | 16 | 4 | 195,492 | 67% | 4.22 | 29.57 | 02:12:59 | 9.59 | 6.00 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:561.1;browser:15.1;desktop application:9.6 |
| 02:13:48 | 47 | 17 | 158,116 | 55% | 13.05 | 37.12 | 02:14:00 | 8.99 | 5.16 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:332.3;desktop application:18.7;browser:15.7 |
| 02:14:48 | 17 | 5 | 137,889 | 48% | 7.33 | 67.07 | 02:15:00 | 9.74 | 5.72 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:616.1;browser:14.7;browser:2.6 |
| 02:15:15 | 80 | 21 | 183,782 | 63% | 6.01 | 29.70 | 02:15:00 | 9.74 | 5.72 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:616.1;browser:14.7;browser:2.6 |
| 02:16:48 | 17 | 7 | 238,130 | 82% | 3.06 | 15.94 | 02:17:01 | 9.86 | 5.75 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:585.4;browser:14.6;browser:14.1 |
| 02:17:15 | 20 | 8 | 183,749 | 63% | 5.95 | 13.63 | 02:17:01 | 9.86 | 5.75 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:585.4;browser:14.6;browser:14.1 |
| 02:17:45 | 51 | 15 | 204,818 | 71% | 4.00 | 35.33 | 02:18:02 | 13.30 | 5.60 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:616.1;mediaanalysisd:32.6;browser:14.0 |
| 02:18:53 | 2 | 2 | 212,662 | 73% | 3.38 | 18.43 | 02:19:02 | 10.61 | 4.60 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:123.8;browser:27.4;browser:18.5 |

Host samples: 121; macOS load lowest 6.90, median 9.40, highest 13.30; VM load lowest 3.55, median 5.67, highest 6.75.

## valkey-io2 (`valkey/`)

Load from 03:24:24 to 05:24:24 local time, 7,200 seconds, 1,019,848,586 requests.

### 5-minute medians

| minutes | from | ops/s | p50 ms | p99 ms | p99.9 ms | highest p99 ms | RSS MiB | used_memory MiB | keys | dead log MiB |
|---|---|---|---|---|---|---|---|---|---|---|
| 0-5 | 03:24:24 | 134,894 | 1.087 | 1.559 | 2.351 | 6.56 | 943.1 | 618.4 | 3,196,335 | - |
| 5-10 | 03:29:24 | 135,269 | 1.087 | 1.539 | 2.503 | 7.84 | 954.9 | 618.0 | 3,010,234 | - |
| 10-15 | 03:34:24 | 137,594 | 1.071 | 1.467 | 2.151 | 6.56 | 672.6 | 618.4 | 3,010,797 | - |
| 15-20 | 03:39:24 | 137,516 | 1.071 | 1.471 | 2.079 | 7.90 | 654.1 | 618.5 | 3,011,473 | - |
| 20-25 | 03:44:24 | 137,286 | 1.071 | 1.479 | 2.063 | 12.99 | 646.1 | 618.4 | 3,010,356 | - |
| 25-30 | 03:49:24 | 145,014 | 1.015 | 1.351 | 1.915 | 7.17 | 646.6 | 619.9 | 3,020,702 | - |
| 30-35 | 03:54:24 | 147,856 | 1.003 | 1.331 | 1.955 | 8.16 | 647.4 | 620.4 | 3,023,934 | - |
| 35-40 | 03:59:24 | 145,850 | 1.011 | 1.359 | 2.043 | 10.37 | 647.2 | 620.3 | 3,024,063 | - |
| 40-45 | 04:04:24 | 145,375 | 1.015 | 1.327 | 2.019 | 6.21 | 647.3 | 619.9 | 3,021,455 | - |
| 45-50 | 04:09:24 | 144,858 | 1.015 | 1.363 | 2.151 | 7.42 | 647.3 | 620.6 | 3,023,992 | - |
| 50-55 | 04:14:24 | 144,630 | 1.015 | 1.383 | 2.143 | 5.89 | 647.4 | 620.2 | 3,023,198 | - |
| 55-60 | 04:19:24 | 144,792 | 1.015 | 1.379 | 2.071 | 6.21 | 647.3 | 620.3 | 3,021,724 | - |
| 60-65 | 04:24:24 | 145,417 | 1.015 | 1.359 | 2.055 | 5.12 | 647.4 | 620.6 | 3,025,040 | - |
| 65-70 | 04:29:24 | 144,308 | 1.023 | 1.435 | 2.295 | 7.71 | 647.3 | 619.6 | 3,019,162 | - |
| 70-75 | 04:34:24 | 145,420 | 1.015 | 1.351 | 2.047 | 8.13 | 647.3 | 620.1 | 3,021,688 | - |
| 75-80 | 04:39:24 | 145,496 | 1.015 | 1.335 | 1.987 | 6.97 | 647.2 | 620.3 | 3,022,543 | - |
| 80-85 | 04:44:24 | 145,011 | 1.015 | 1.367 | 2.071 | 5.50 | 647.2 | 620.1 | 3,022,114 | - |
| 85-90 | 04:49:24 | 145,740 | 1.015 | 1.359 | 2.039 | 8.19 | 647.3 | 620.4 | 3,022,828 | - |
| 90-95 | 04:54:24 | 147,324 | 1.007 | 1.319 | 1.891 | 8.89 | 647.5 | 620.4 | 3,023,232 | - |
| 95-100 | 04:59:24 | 144,650 | 1.015 | 1.395 | 2.143 | 7.62 | 647.5 | 620.0 | 3,021,158 | - |
| 100-105 | 05:04:24 | 145,348 | 1.015 | 1.351 | 2.071 | 5.15 | 647.5 | 619.8 | 3,019,172 | - |
| 105-110 | 05:09:24 | 144,805 | 1.015 | 1.379 | 2.175 | 7.93 | 647.1 | 619.8 | 3,019,823 | - |
| 110-115 | 05:14:24 | 145,512 | 1.015 | 1.359 | 2.015 | 8.10 | 647.1 | 620.2 | 3,022,163 | - |
| 115-120 | 05:19:24 | 145,742 | 1.015 | 1.335 | 2.047 | 7.26 | 647.0 | 619.9 | 3,020,917 | - |

### First 30 minutes against the last 30 minutes

| median of | first 30 min | last 30 min | change |
|---|---|---|---|
| ops/s | 137,443 | 145,526 | +5.9% |
| p50 ms | 1.071 | 1.015 | -5.2% |
| p99 ms | 1.479 | 1.359 | -8.1% |
| p99.9 ms | 2.175 | 2.039 | -6.3% |
| RSS MiB | 660.5 | 647.3 | -2.0% |
| used_memory MiB | 618.5 | 620.0 | +0.2% |
| keys | 3,012,437 | 3,020,944 | +0.3% |
| dead log MiB | - | - | - |

Whole run: median 143,282 ops/s, lowest second 83,107, 1st percentile 114,836, highest 156,173; median p50 1.031 ms, p99 1.391 ms, p99.9 2.095 ms.

### Dips: seconds below 90% of the median of their 5 minutes

575 of 7,200 seconds, in 281 dips: 260 with the lowest second at 75% to 90% of the median, 21 at 50% to 75%, 0 below 50%. 129 dips are one second long.

| minutes | seconds below 90% | seconds below 75% | lowest second, ops/s | highest p99 ms | macOS load, median | macOS load, highest |
|---|---|---|---|---|---|---|
| 0-30 | 134 | 6 | 83,107 | 12.99 | 5.56 | 7.06 |
| 30-60 | 145 | 6 | 97,493 | 10.37 | 5.52 | 6.93 |
| 60-90 | 152 | 6 | 95,587 | 8.19 | 6.12 | 11.52 |
| 90-120 | 144 | 5 | 105,703 | 8.89 | 5.63 | 10.51 |

| at | span s | low seconds | lowest ops/s | of the median | highest p99 ms | highest p99.9 ms | host sample at | macOS load | VM load | VM pages swapped in / out since the sample before | other containers running | busiest host processes (% of a core) |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 03:24:34 | 1 | 1 | 105,198 | 78% | 6.56 | 13.89 | 03:24:27 | 5.55 | 2.85 | 186 / 0 | none | com.apple.Virtualization.VirtualMachine:377.7;browser:15.1;browser:4.1 |
| 03:24:55 | 1 | 1 | 118,468 | 88% | 3.76 | 22.14 | 03:24:27 | 5.55 | 2.85 | 186 / 0 | none | com.apple.Virtualization.VirtualMachine:377.7;browser:15.1;browser:4.1 |
| 03:25:06 | 1 | 1 | 114,384 | 85% | 3.82 | 25.98 | 03:25:27 | 7.06 | 3.20 | 6 / 0 | none | com.apple.Virtualization.VirtualMachine:382.3;browser:14.4;desktop application:3.5 |
| 03:26:00 | 1 | 1 | 114,836 | 85% | 2.77 | 5.60 | 03:26:27 | 5.84 | 3.29 | 7 / 0 | none | com.apple.Virtualization.VirtualMachine:379.4;browser:15.0;locationd:5.4 |
| 03:26:13 | 1 | 1 | 118,915 | 88% | 3.57 | 8.77 | 03:26:27 | 5.84 | 3.29 | 7 / 0 | none | com.apple.Virtualization.VirtualMachine:379.4;browser:15.0;locationd:5.4 |
| 03:26:47 | 1 | 1 | 113,110 | 84% | 5.44 | 31.49 | 03:26:27 | 5.84 | 3.29 | 7 / 0 | none | com.apple.Virtualization.VirtualMachine:379.4;browser:15.0;locationd:5.4 |
| 03:27:03 | 2 | 2 | 109,060 | 81% | 3.97 | 36.09 | 03:27:28 | 5.81 | 2.86 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:379.3;browser:15.0;browser:12.5 |
| 03:27:16 | 1 | 1 | 117,873 | 87% | 2.22 | 19.58 | 03:27:28 | 5.81 | 2.86 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:379.3;browser:15.0;browser:12.5 |
| 03:27:27 | 11 | 4 | 115,052 | 85% | 4.38 | 27.01 | 03:27:28 | 5.81 | 2.86 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:379.3;browser:15.0;browser:12.5 |
| 03:28:00 | 1 | 1 | 119,779 | 89% | 2.51 | 4.19 | 03:28:28 | 6.59 | 3.23 | 13 / 0 | none | com.apple.Virtualization.VirtualMachine:274.3;browser:81.4;browser:16.9 |
| 03:28:12 | 23 | 5 | 98,510 | 73% | 5.57 | 40.96 | 03:28:28 | 6.59 | 3.23 | 13 / 0 | none | com.apple.Virtualization.VirtualMachine:274.3;browser:81.4;browser:16.9 |
| 03:29:17 | 11 | 3 | 101,779 | 75% | 6.21 | 17.92 | 03:29:28 | 5.63 | 3.14 | 2 / 0 | none | com.apple.Virtualization.VirtualMachine:374.3;browser:23.9;browser:4.5 |
| 03:29:46 | 3 | 2 | 108,665 | 80% | 4.64 | 11.84 | 03:29:28 | 5.63 | 3.14 | 2 / 0 | none | com.apple.Virtualization.VirtualMachine:374.3;browser:23.9;browser:4.5 |
| 03:30:08 | 1 | 1 | 117,588 | 87% | 3.41 | 17.54 | 03:30:29 | 5.89 | 3.13 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:376.2;mediaanalysisd:70.2;browser:16.8 |
| 03:30:32 | 42 | 8 | 83,107 | 61% | 7.07 | 25.98 | 03:30:29 | 5.89 | 3.13 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:376.2;mediaanalysisd:70.2;browser:16.8 |
| 03:31:27 | 1 | 1 | 93,117 | 69% | 7.84 | 38.40 | 03:31:29 | 5.61 | 3.14 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:374.0;browser:14.0;ReportCrash:8.3 |
| 03:31:48 | 2 | 2 | 100,133 | 74% | 3.63 | 22.14 | 03:31:29 | 5.61 | 3.14 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:374.0;browser:14.0;ReportCrash:8.3 |
| 03:32:34 | 15 | 3 | 113,966 | 84% | 5.66 | 16.06 | 03:32:29 | 5.27 | 2.92 | 5 / 0 | none | com.apple.Virtualization.VirtualMachine:388.2;browser:14.0;browser:8.1 |
| 03:33:16 | 1 | 1 | 121,710 | 90% | 2.81 | 7.33 | 03:33:30 | 5.17 | 2.86 | 3 / 0 | none | com.apple.Virtualization.VirtualMachine:275.4;browser:183.1;browser:16.3 |
| 03:33:29 | 6 | 2 | 112,755 | 83% | 5.21 | 19.20 | 03:33:30 | 5.17 | 2.86 | 3 / 0 | none | com.apple.Virtualization.VirtualMachine:275.4;browser:183.1;browser:16.3 |
| 03:33:48 | 2 | 2 | 109,250 | 81% | 5.60 | 22.66 | 03:33:30 | 5.17 | 2.86 | 3 / 0 | none | com.apple.Virtualization.VirtualMachine:275.4;browser:183.1;browser:16.3 |
| 03:34:19 | 1 | 1 | 115,203 | 85% | 5.50 | 31.87 | 03:34:30 | 6.14 | 3.43 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:370.3;browser:12.9;browser:7.4 |
| 03:35:04 | 1 | 1 | 116,184 | 84% | 2.72 | 25.86 | 03:35:30 | 5.53 | 4.02 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:392.2;browser:15.5;browser:4.3 |
| 03:35:19 | 1 | 1 | 122,544 | 89% | 2.50 | 7.62 | 03:35:30 | 5.53 | 4.02 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:392.2;browser:15.5;browser:4.3 |
| 03:35:48 | 1 | 1 | 123,020 | 89% | 2.81 | 4.22 | 03:35:30 | 5.53 | 4.02 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:392.2;browser:15.5;browser:4.3 |
| 03:35:59 | 2 | 2 | 89,774 | 65% | 6.56 | 57.60 | 03:35:30 | 5.53 | 4.02 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:392.2;browser:15.5;browser:4.3 |
| 03:36:19 | 1 | 1 | 116,831 | 85% | 3.63 | 11.58 | 03:36:31 | 5.23 | 3.33 | 2 / 0 | none | com.apple.Virtualization.VirtualMachine:390.4;browser:13.2;browser:7.1 |
| 03:36:34 | 1 | 1 | 120,136 | 87% | 2.10 | 9.28 | 03:36:31 | 5.23 | 3.33 | 2 / 0 | none | com.apple.Virtualization.VirtualMachine:390.4;browser:13.2;browser:7.1 |
| 03:36:48 | 13 | 4 | 112,730 | 82% | 3.50 | 17.66 | 03:36:31 | 5.23 | 3.33 | 2 / 0 | none | com.apple.Virtualization.VirtualMachine:390.4;browser:13.2;browser:7.1 |
| 03:37:15 | 1 | 1 | 121,906 | 89% | 2.13 | 9.15 | 03:37:31 | 5.45 | 3.05 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:381.9;browser:13.2;browser:9.5 |
| 03:37:34 | 16 | 4 | 119,618 | 87% | 3.38 | 15.94 | 03:37:31 | 5.45 | 3.05 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:381.9;browser:13.2;browser:9.5 |
| 03:38:30 | 1 | 1 | 121,991 | 89% | 1.63 | 25.60 | 03:38:31 | 6.41 | 2.87 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:261.7;browser:193.5;browser:15.5 |
| 03:38:48 | 2 | 2 | 119,873 | 87% | 3.15 | 9.47 | 03:38:31 | 6.41 | 2.87 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:261.7;browser:193.5;browser:15.5 |
| 03:39:18 | 10 | 4 | 117,735 | 86% | 2.70 | 21.63 | 03:39:32 | 5.58 | 3.03 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:381.9;browser:13.6;browser:6.4 |
| 03:39:44 | 1 | 1 | 104,073 | 76% | 4.29 | 40.45 | 03:39:32 | 5.58 | 3.03 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:381.9;browser:13.6;browser:6.4 |
| 03:40:04 | 15 | 3 | 118,599 | 86% | 3.10 | 27.26 | 03:40:32 | 5.72 | 3.11 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:381.0;browser:14.2;browser:4.6 |
| 03:40:41 | 1 | 1 | 114,514 | 83% | 7.90 | 16.32 | 03:40:32 | 5.72 | 3.11 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:381.0;browser:14.2;browser:4.6 |
| 03:41:01 | 1 | 1 | 117,203 | 85% | 4.13 | 22.66 | 03:40:32 | 5.72 | 3.11 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:381.0;browser:14.2;browser:4.6 |
| 03:41:18 | 1 | 1 | 121,476 | 88% | 2.32 | 4.93 | 03:41:32 | 5.61 | 2.85 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:374.8;browser:13.9;browser:4.3 |
| 03:41:34 | 1 | 1 | 120,553 | 88% | 3.89 | 9.47 | 03:41:32 | 5.61 | 2.85 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:374.8;browser:13.9;browser:4.3 |
| 03:41:45 | 8 | 2 | 120,390 | 88% | 2.86 | 23.42 | 03:41:32 | 5.61 | 2.85 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:374.8;browser:13.9;browser:4.3 |
| 03:42:18 | 1 | 1 | 122,458 | 89% | 1.98 | 9.34 | 03:42:33 | 5.76 | 3.15 | 5 / 0 | none | com.apple.Virtualization.VirtualMachine:374.0;browser:12.6;browser:9.5 |
| 03:42:33 | 10 | 2 | 105,866 | 77% | 4.13 | 17.02 | 03:42:33 | 5.76 | 3.15 | 5 / 0 | none | com.apple.Virtualization.VirtualMachine:374.0;browser:12.6;browser:9.5 |
| 03:43:16 | 2 | 2 | 122,557 | 89% | 3.17 | 7.97 | 03:43:33 | 5.31 | 3.00 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:269.6;browser:195.1;browser:16.0 |
| 03:43:32 | 3 | 3 | 107,893 | 78% | 3.29 | 43.01 | 03:43:33 | 5.31 | 3.00 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:269.6;browser:195.1;browser:16.0 |
| 03:44:22 | 1 | 1 | 115,329 | 84% | 3.10 | 19.58 | 03:44:33 | 6.37 | 2.88 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:387.9;browser:12.5;browser:2.8 |
| 03:44:34 | 1 | 1 | 110,294 | 80% | 5.89 | 17.41 | 03:44:33 | 6.37 | 2.88 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:387.9;browser:12.5;browser:2.8 |
| 03:45:13 | 4 | 2 | 114,939 | 84% | 3.29 | 19.71 | 03:45:34 | 5.88 | 3.12 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:382.5;browser:13.1;browser:4.7 |
| 03:45:34 | 1 | 1 | 114,484 | 83% | 3.39 | 18.30 | 03:45:34 | 5.88 | 3.12 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:382.5;browser:13.1;browser:4.7 |
| 03:45:58 | 6 | 4 | 111,385 | 81% | 3.62 | 32.51 | 03:45:34 | 5.88 | 3.12 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:382.5;browser:13.1;browser:4.7 |
| 03:46:34 | 1 | 1 | 120,206 | 88% | 2.78 | 17.66 | 03:46:34 | 5.03 | 3.31 | 2 / 0 | none | com.apple.Virtualization.VirtualMachine:379.1;browser:13.3;browser:5.4 |
| 03:46:49 | 12 | 4 | 117,093 | 85% | 3.21 | 19.45 | 03:46:34 | 5.03 | 3.31 | 2 / 0 | none | com.apple.Virtualization.VirtualMachine:379.1;browser:13.3;browser:5.4 |
| 03:47:17 | 2 | 2 | 119,753 | 87% | 3.36 | 5.18 | 03:47:34 | 5.32 | 3.27 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:391.0;browser:13.7;desktop application:10.9 |
| 03:47:34 | 10 | 3 | 116,343 | 85% | 2.42 | 34.81 | 03:47:34 | 5.32 | 3.27 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:391.0;browser:13.7;desktop application:10.9 |
| 03:48:11 | 1 | 1 | 116,473 | 85% | 3.10 | 8.70 | 03:48:35 | 5.52 | 3.41 | 4 / 0 | none | com.apple.Virtualization.VirtualMachine:270.4;browser:121.2;browser:15.2 |
| 03:48:34 | 1 | 1 | 87,854 | 64% | 12.99 | 32.77 | 03:48:35 | 5.52 | 3.41 | 4 / 0 | none | com.apple.Virtualization.VirtualMachine:270.4;browser:121.2;browser:15.2 |
| 03:48:49 | 1 | 1 | 117,480 | 86% | 3.65 | 7.20 | 03:48:35 | 5.52 | 3.41 | 4 / 0 | none | com.apple.Virtualization.VirtualMachine:270.4;browser:121.2;browser:15.2 |
| 03:49:04 | 1 | 1 | 122,255 | 89% | 1.79 | 18.43 | 03:48:35 | 5.52 | 3.41 | 4 / 0 | none | com.apple.Virtualization.VirtualMachine:270.4;browser:121.2;browser:15.2 |
| 03:49:18 | 17 | 5 | 117,035 | 81% | 3.85 | 19.07 | 03:49:35 | 5.50 | 3.40 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:380.9;browser:12.5;browser:4.6 |
| 03:49:45 | 5 | 3 | 116,487 | 80% | 7.17 | 10.94 | 03:49:35 | 5.50 | 3.40 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:380.9;browser:12.5;browser:4.6 |
| 03:50:00 | 15 | 3 | 125,309 | 86% | 2.65 | 18.94 | 03:49:35 | 5.50 | 3.40 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:380.9;browser:12.5;browser:4.6 |
| 03:50:48 | 1 | 1 | 127,923 | 88% | 1.91 | 5.05 | 03:50:35 | 5.35 | 3.19 | 2 / 0 | none | com.apple.Virtualization.VirtualMachine:387.2;browser:13.0;ReportCrash:8.6 |
| 03:51:00 | 5 | 2 | 122,229 | 84% | 3.06 | 17.02 | 03:50:35 | 5.35 | 3.19 | 2 / 0 | none | com.apple.Virtualization.VirtualMachine:387.2;browser:13.0;ReportCrash:8.6 |
| 03:51:19 | 1 | 1 | 125,433 | 86% | 3.79 | 12.73 | 03:51:36 | 5.03 | 3.31 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:375.4;browser:14.6;ReportCrash:4.3 |
| 03:51:55 | 2 | 2 | 122,034 | 84% | 2.77 | 27.14 | 03:51:36 | 5.03 | 3.31 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:375.4;browser:14.6;ReportCrash:4.3 |
| 03:52:18 | 1 | 1 | 129,312 | 89% | 2.35 | 5.34 | 03:52:36 | 5.23 | 3.46 | 18 / 0 | none | com.apple.Virtualization.VirtualMachine:384.2;browser:13.0;browser:10.4 |
| 03:52:34 | 1 | 1 | 119,990 | 83% | 4.67 | 18.69 | 03:52:36 | 5.23 | 3.46 | 18 / 0 | none | com.apple.Virtualization.VirtualMachine:384.2;browser:13.0;browser:10.4 |
| 03:52:45 | 1 | 1 | 117,974 | 81% | 4.86 | 23.30 | 03:52:36 | 5.23 | 3.46 | 18 / 0 | none | com.apple.Virtualization.VirtualMachine:384.2;browser:13.0;browser:10.4 |
| 03:53:18 | 1 | 1 | 122,407 | 84% | 2.90 | 5.25 | 03:53:36 | 4.78 | 3.26 | 2 / 0 | none | com.apple.Virtualization.VirtualMachine:311.5;browser:154.8;browser:16.2 |
| 03:53:34 | 2 | 2 | 121,807 | 84% | 3.63 | 27.39 | 03:53:36 | 4.78 | 3.26 | 2 / 0 | none | com.apple.Virtualization.VirtualMachine:311.5;browser:154.8;browser:16.2 |
| 03:53:48 | 2 | 2 | 128,681 | 89% | 1.90 | 17.02 | 03:53:36 | 4.78 | 3.26 | 2 / 0 | none | com.apple.Virtualization.VirtualMachine:311.5;browser:154.8;browser:16.2 |
| 03:54:26 | 9 | 2 | 128,773 | 87% | 1.79 | 24.96 | 03:54:37 | 5.26 | 3.03 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:379.4;mediaanalysisd:76.9;browser:16.9 |
| 03:55:00 | 1 | 1 | 131,426 | 89% | 2.21 | 3.65 | 03:54:37 | 5.26 | 3.03 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:379.4;mediaanalysisd:76.9;browser:16.9 |
| 03:55:16 | 4 | 3 | 124,830 | 84% | 4.64 | 18.18 | 03:55:37 | 5.19 | 3.39 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:394.4;browser:12.3;browser:3.1 |
| 03:55:49 | 1 | 1 | 125,151 | 85% | 2.99 | 9.15 | 03:55:37 | 5.19 | 3.39 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:394.4;browser:12.3;browser:3.1 |
| 03:56:06 | 1 | 1 | 111,538 | 75% | 8.16 | 24.32 | 03:55:37 | 5.19 | 3.39 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:394.4;browser:12.3;browser:3.1 |
| 03:56:56 | 9 | 3 | 103,975 | 70% | 7.90 | 22.14 | 03:56:37 | 5.28 | 3.55 | 11 / 0 | none | com.apple.Virtualization.VirtualMachine:392.7;browser:13.1;browser:3.0 |
| 03:57:18 | 5 | 3 | 125,935 | 85% | 2.32 | 8.57 | 03:57:38 | 5.70 | 3.39 | 8 / 0 | none | com.apple.Virtualization.VirtualMachine:374.7;browser:13.3;browser:9.8 |
| 03:57:47 | 1 | 1 | 114,487 | 77% | 6.85 | 27.14 | 03:57:38 | 5.70 | 3.39 | 8 / 0 | none | com.apple.Virtualization.VirtualMachine:374.7;browser:13.3;browser:9.8 |
| 03:58:16 | 3 | 3 | 126,646 | 86% | 2.42 | 25.09 | 03:58:38 | 5.24 | 3.50 | 9 / 0 | none | com.apple.Virtualization.VirtualMachine:302.5;browser:153.8;browser:16.1 |
| 03:58:37 | 13 | 6 | 119,656 | 81% | 4.22 | 28.03 | 03:58:38 | 5.24 | 3.50 | 9 / 0 | none | com.apple.Virtualization.VirtualMachine:302.5;browser:153.8;browser:16.1 |
| 03:59:03 | 1 | 1 | 122,853 | 83% | 2.58 | 14.97 | 03:58:38 | 5.24 | 3.50 | 9 / 0 | none | com.apple.Virtualization.VirtualMachine:302.5;browser:153.8;browser:16.1 |
| 03:59:18 | 17 | 7 | 109,280 | 75% | 10.37 | 25.86 | 03:59:38 | 5.72 | 3.68 | 3 / 0 | none | com.apple.Virtualization.VirtualMachine:388.2;browser:15.1;ReportCrash:7.4 |
| 03:59:51 | 29 | 7 | 117,222 | 80% | 3.74 | 16.77 | 03:59:38 | 5.72 | 3.68 | 3 / 0 | none | com.apple.Virtualization.VirtualMachine:388.2;browser:15.1;ReportCrash:7.4 |
| 04:00:33 | 12 | 3 | 116,467 | 80% | 5.25 | 11.13 | 04:00:39 | 6.10 | 3.44 | 6 / 0 | none | com.apple.Virtualization.VirtualMachine:390.3;browser:12.8;ReportCrash:9.0 |
| 04:00:57 | 23 | 5 | 120,108 | 82% | 3.69 | 26.50 | 04:00:39 | 6.10 | 3.44 | 6 / 0 | none | com.apple.Virtualization.VirtualMachine:390.3;browser:12.8;ReportCrash:9.0 |
| 04:01:33 | 1 | 1 | 121,112 | 83% | 4.19 | 20.99 | 04:01:39 | 5.44 | 3.73 | 10 / 0 | none | com.apple.Virtualization.VirtualMachine:393.9;browser:13.2;browser:4.1 |
| 04:01:48 | 16 | 4 | 100,550 | 69% | 6.94 | 17.79 | 04:01:39 | 5.44 | 3.73 | 10 / 0 | none | com.apple.Virtualization.VirtualMachine:393.9;browser:13.2;browser:4.1 |
| 04:02:34 | 1 | 1 | 126,808 | 87% | 2.03 | 9.41 | 04:02:39 | 4.94 | 3.43 | 8 / 0 | none | com.apple.Virtualization.VirtualMachine:389.0;browser:13.6;browser:5.8 |
| 04:02:48 | 2 | 2 | 112,305 | 77% | 4.54 | 38.14 | 04:02:39 | 4.94 | 3.43 | 8 / 0 | none | com.apple.Virtualization.VirtualMachine:389.0;browser:13.6;browser:5.8 |
| 04:03:00 | 1 | 1 | 129,066 | 88% | 1.66 | 3.85 | 04:02:39 | 4.94 | 3.43 | 8 / 0 | none | com.apple.Virtualization.VirtualMachine:389.0;browser:13.6;browser:5.8 |
| 04:03:18 | 11 | 3 | 124,758 | 86% | 2.65 | 10.88 | 04:03:40 | 5.23 | 3.39 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:299.3;browser:162.5;browser:15.6 |
| 04:03:39 | 11 | 2 | 116,236 | 80% | 4.70 | 13.57 | 04:03:40 | 5.23 | 3.39 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:299.3;browser:162.5;browser:15.6 |
| 04:04:04 | 1 | 1 | 126,816 | 87% | 1.81 | 11.84 | 04:03:40 | 5.23 | 3.39 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:299.3;browser:162.5;browser:15.6 |
| 04:04:23 | 12 | 3 | 124,173 | 85% | 3.21 | 35.07 | 04:04:40 | 5.08 | 3.06 | 4 / 0 | none | com.apple.Virtualization.VirtualMachine:391.9;browser:13.3;browser:4.6 |
| 04:04:48 | 2 | 2 | 118,855 | 82% | 4.13 | 9.86 | 04:04:40 | 5.08 | 3.06 | 4 / 0 | none | com.apple.Virtualization.VirtualMachine:391.9;browser:13.3;browser:4.6 |
| 04:05:00 | 6 | 2 | 118,183 | 81% | 5.60 | 23.68 | 04:04:40 | 5.08 | 3.06 | 4 / 0 | none | com.apple.Virtualization.VirtualMachine:391.9;browser:13.3;browser:4.6 |
| 04:05:19 | 1 | 1 | 109,679 | 75% | 6.21 | 37.38 | 04:05:40 | 4.75 | 3.62 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:382.6;browser:13.5;browser:4.4 |
| 04:06:09 | 5 | 2 | 123,527 | 85% | 2.08 | 31.10 | 04:05:40 | 4.75 | 3.62 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:382.6;browser:13.5;browser:4.4 |
| 04:06:35 | 1 | 1 | 130,582 | 90% | 2.16 | 11.20 | 04:06:40 | 4.96 | 3.42 | 4 / 0 | none | com.apple.Virtualization.VirtualMachine:375.5;browser:12.9;ReportCrash:6.9 |
| 04:06:49 | 12 | 3 | 109,094 | 75% | 6.01 | 31.74 | 04:06:40 | 4.96 | 3.42 | 4 / 0 | none | com.apple.Virtualization.VirtualMachine:375.5;browser:12.9;ReportCrash:6.9 |
| 04:07:19 | 1 | 1 | 127,710 | 88% | 1.50 | 18.56 | 04:07:41 | 5.47 | 3.34 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:399.2;browser:15.4;ReportCrash:13.5 |
| 04:07:34 | 1 | 1 | 129,331 | 89% | 3.10 | 6.50 | 04:07:41 | 5.47 | 3.34 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:399.2;browser:15.4;ReportCrash:13.5 |
| 04:07:50 | 1 | 1 | 124,088 | 85% | 3.33 | 28.29 | 04:07:41 | 5.47 | 3.34 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:399.2;browser:15.4;ReportCrash:13.5 |
| 04:08:16 | 2 | 2 | 123,148 | 85% | 2.99 | 15.68 | 04:08:41 | 4.89 | 3.01 | 12 / 0 | none | com.apple.Virtualization.VirtualMachine:279.4;browser:201.9;browser:15.4 |
| 04:08:34 | 16 | 3 | 120,660 | 83% | 3.23 | 19.07 | 04:08:41 | 4.89 | 3.01 | 12 / 0 | none | com.apple.Virtualization.VirtualMachine:279.4;browser:201.9;browser:15.4 |
| 04:09:17 | 3 | 3 | 122,808 | 84% | 4.08 | 16.25 | 04:09:41 | 5.07 | 3.26 | 0 / 2 | none | com.apple.Virtualization.VirtualMachine:392.8;browser:12.6;desktop application:3.6 |
| 04:09:30 | 1 | 1 | 129,278 | 89% | 2.40 | 19.20 | 04:09:41 | 5.07 | 3.26 | 0 / 2 | none | com.apple.Virtualization.VirtualMachine:392.8;browser:12.6;desktop application:3.6 |
| 04:09:59 | 8 | 3 | 121,793 | 84% | 4.38 | 12.61 | 04:09:41 | 5.07 | 3.26 | 0 / 2 | none | com.apple.Virtualization.VirtualMachine:392.8;browser:12.6;desktop application:3.6 |
| 04:10:21 | 1 | 1 | 123,589 | 85% | 4.48 | 24.96 | 04:10:42 | 5.69 | 3.35 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:382.2;browser:12.9;desktop application:5.0 |
| 04:10:34 | 1 | 1 | 130,310 | 90% | 2.37 | 11.84 | 04:10:42 | 5.69 | 3.35 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:382.2;browser:12.9;desktop application:5.0 |
| 04:10:49 | 1 | 1 | 127,461 | 88% | 2.29 | 7.65 | 04:10:42 | 5.69 | 3.35 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:382.2;browser:12.9;desktop application:5.0 |
| 04:11:11 | 9 | 3 | 120,792 | 83% | 3.66 | 30.98 | 04:10:42 | 5.69 | 3.35 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:382.2;browser:12.9;desktop application:5.0 |
| 04:11:48 | 13 | 4 | 97,493 | 67% | 7.33 | 34.81 | 04:11:42 | 5.71 | 2.88 | 0 / 29 | none | com.apple.Virtualization.VirtualMachine:393.4;mediaanalysisd:69.2;browser:17.2 |
| 04:12:33 | 2 | 2 | 125,439 | 87% | 2.96 | 7.93 | 04:12:42 | 5.59 | 3.76 | 7 / 35 | none | com.apple.Virtualization.VirtualMachine:388.5;browser:14.1;browser:4.3 |
| 04:12:47 | 1 | 1 | 125,725 | 87% | 2.19 | 14.72 | 04:12:42 | 5.59 | 3.76 | 7 / 35 | none | com.apple.Virtualization.VirtualMachine:388.5;browser:14.1;browser:4.3 |
| 04:13:18 | 2 | 2 | 127,615 | 88% | 2.38 | 9.79 | 04:13:43 | 6.24 | 3.28 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:376.9;browser:13.2;browser:5.4 |
| 04:13:34 | 4 | 2 | 125,972 | 87% | 2.00 | 20.86 | 04:13:43 | 6.24 | 3.28 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:376.9;browser:13.2;browser:5.4 |
| 04:13:48 | 13 | 4 | 120,979 | 84% | 7.42 | 16.13 | 04:13:43 | 6.24 | 3.28 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:376.9;browser:13.2;browser:5.4 |
| 04:14:27 | 15 | 3 | 118,031 | 82% | 4.13 | 24.32 | 04:14:43 | 6.00 | 3.12 | 4 / 61 | none | com.apple.Virtualization.VirtualMachine:385.6;browser:14.1;browser:5.2 |
| 04:15:18 | 2 | 2 | 124,039 | 86% | 3.20 | 11.01 | 04:15:43 | 6.93 | 3.34 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:380.8;browser:12.6;browser:5.2 |
| 04:15:49 | 1 | 1 | 128,438 | 89% | 1.95 | 8.32 | 04:15:43 | 6.93 | 3.34 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:380.8;browser:12.6;browser:5.2 |
| 04:16:08 | 7 | 2 | 121,073 | 84% | 5.89 | 25.09 | 04:15:43 | 6.93 | 3.34 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:380.8;browser:12.6;browser:5.2 |
| 04:16:49 | 10 | 2 | 117,846 | 81% | 4.74 | 16.13 | 04:16:44 | 6.40 | 3.24 | 2 / 43 | none | com.apple.Virtualization.VirtualMachine:390.2;browser:14.6;ReportCrash:4.8 |
| 04:17:43 | 1 | 1 | 120,646 | 83% | 4.61 | 25.73 | 04:17:44 | 6.32 | 3.29 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:262.5;browser:199.4;browser:16.7 |
| 04:18:33 | 1 | 1 | 119,976 | 83% | 2.46 | 33.53 | 04:18:44 | 6.74 | 3.46 | 0 / 32 | none | com.apple.Virtualization.VirtualMachine:379.8;mediaanalysisd:83.3;browser:17.7 |
| 04:18:49 | 1 | 1 | 127,356 | 88% | 2.75 | 23.93 | 04:18:44 | 6.74 | 3.46 | 0 / 32 | none | com.apple.Virtualization.VirtualMachine:379.8;mediaanalysisd:83.3;browser:17.7 |
| 04:20:00 | 5 | 2 | 111,809 | 77% | 6.21 | 19.71 | 04:19:45 | 6.85 | 3.40 | 0 / 52 | none | com.apple.Virtualization.VirtualMachine:384.0;browser:13.7;browser:4.3 |
| 04:20:34 | 1 | 1 | 128,211 | 89% | 3.15 | 8.57 | 04:20:45 | 5.37 | 3.48 | 4 / 17 | none | com.apple.Virtualization.VirtualMachine:383.3;browser:13.8;browser:8.5 |
| 04:20:49 | 6 | 2 | 123,168 | 85% | 2.93 | 23.42 | 04:20:45 | 5.37 | 3.48 | 4 / 17 | none | com.apple.Virtualization.VirtualMachine:383.3;browser:13.8;browser:8.5 |
| 04:21:19 | 1 | 1 | 125,063 | 86% | 3.69 | 9.98 | 04:21:45 | 5.57 | 3.22 | 0 / 31 | none | com.apple.Virtualization.VirtualMachine:253.2;browser:217.3;browser:15.0 |
| 04:21:33 | 2 | 2 | 125,344 | 87% | 2.35 | 7.04 | 04:21:45 | 5.57 | 3.22 | 0 / 31 | none | com.apple.Virtualization.VirtualMachine:253.2;browser:217.3;browser:15.0 |
| 04:21:45 | 1 | 1 | 126,236 | 87% | 2.33 | 15.55 | 04:21:45 | 5.57 | 3.22 | 0 / 31 | none | com.apple.Virtualization.VirtualMachine:253.2;browser:217.3;browser:15.0 |
| 04:21:59 | 1 | 1 | 126,562 | 87% | 1.94 | 8.51 | 04:21:45 | 5.57 | 3.22 | 0 / 31 | none | com.apple.Virtualization.VirtualMachine:253.2;browser:217.3;browser:15.0 |
| 04:22:19 | 17 | 4 | 101,751 | 70% | 4.48 | 23.30 | 04:22:46 | 5.17 | 3.06 | 3 / 26 | none | com.apple.Virtualization.VirtualMachine:384.7;browser:12.5;browser:3.1 |
| 04:23:18 | 8 | 3 | 122,145 | 84% | 2.45 | 18.30 | 04:23:46 | 5.70 | 3.12 | 0 / 37 | none | com.apple.Virtualization.VirtualMachine:376.0;browser:13.8;desktop application:4.1 |
| 04:23:49 | 1 | 1 | 123,796 | 85% | 4.13 | 21.12 | 04:23:46 | 5.70 | 3.12 | 0 / 37 | none | com.apple.Virtualization.VirtualMachine:376.0;browser:13.8;desktop application:4.1 |
| 04:24:17 | 9 | 3 | 113,426 | 78% | 3.29 | 29.18 | 04:24:47 | 5.14 | 3.50 | 4 / 8 | none | com.apple.Virtualization.VirtualMachine:376.8;browser:14.2;ReportCrash:3.5 |
| 04:24:59 | 8 | 2 | 126,548 | 87% | 2.58 | 16.00 | 04:24:47 | 5.14 | 3.50 | 4 / 8 | none | com.apple.Virtualization.VirtualMachine:376.8;browser:14.2;ReportCrash:3.5 |
| 04:25:18 | 1 | 1 | 129,589 | 89% | 2.03 | 3.90 | 04:25:47 | 5.41 | 3.48 | 2 / 49 | none | com.apple.Virtualization.VirtualMachine:398.3;browser:14.7;ReportCrash:4.4 |
| 04:25:56 | 1 | 1 | 122,763 | 84% | 5.12 | 21.50 | 04:25:47 | 5.41 | 3.48 | 2 / 49 | none | com.apple.Virtualization.VirtualMachine:398.3;browser:14.7;ReportCrash:4.4 |
| 04:26:18 | 10 | 2 | 129,044 | 89% | 2.02 | 5.25 | 04:26:47 | 5.37 | 3.55 | 3 / 11 | none | com.apple.Virtualization.VirtualMachine:328.2;browser:87.6;browser:16.8 |
| 04:26:46 | 1 | 1 | 122,868 | 84% | 2.96 | 17.02 | 04:26:47 | 5.37 | 3.55 | 3 / 11 | none | com.apple.Virtualization.VirtualMachine:328.2;browser:87.6;browser:16.8 |
| 04:27:34 | 14 | 4 | 122,713 | 84% | 4.42 | 16.64 | 04:27:48 | 5.11 | 3.25 | 0 / 71 | none | com.apple.Virtualization.VirtualMachine:391.4;mediaanalysisd:72.3;browser:17.9 |
| 04:28:18 | 8 | 3 | 120,714 | 83% | 3.33 | 24.83 | 04:28:48 | 5.45 | 2.87 | 7 / 50 | none | com.apple.Virtualization.VirtualMachine:380.2;replayd:74.1;browser:16.9 |
| 04:28:41 | 9 | 3 | 120,920 | 83% | 2.56 | 9.60 | 04:28:48 | 5.45 | 2.87 | 7 / 50 | none | com.apple.Virtualization.VirtualMachine:380.2;replayd:74.1;browser:16.9 |
| 04:29:12 | 7 | 2 | 110,299 | 76% | 3.10 | 40.70 | 04:28:48 | 5.45 | 2.87 | 7 / 50 | none | com.apple.Virtualization.VirtualMachine:380.2;replayd:74.1;browser:16.9 |
| 04:29:34 | 1 | 1 | 124,577 | 86% | 2.03 | 6.62 | 04:29:48 | 5.63 | 3.31 | 0 / 13 | none | com.apple.Virtualization.VirtualMachine:388.7;browser:13.1;browser:2.7 |
| 04:29:48 | 2 | 2 | 119,507 | 83% | 3.71 | 8.96 | 04:29:48 | 5.63 | 3.31 | 0 / 13 | none | com.apple.Virtualization.VirtualMachine:388.7;browser:13.1;browser:2.7 |
| 04:30:02 | 1 | 1 | 115,015 | 80% | 3.65 | 22.66 | 04:29:48 | 5.63 | 3.31 | 0 / 13 | none | com.apple.Virtualization.VirtualMachine:388.7;browser:13.1;browser:2.7 |
| 04:30:26 | 9 | 4 | 126,433 | 88% | 3.63 | 27.52 | 04:30:48 | 6.69 | 3.75 | 1 / 60 | none | com.apple.Virtualization.VirtualMachine:383.6;browser:13.8;desktop application:5.3 |
| 04:30:52 | 1 | 1 | 114,407 | 79% | 1.97 | 69.12 | 04:30:48 | 6.69 | 3.75 | 1 / 60 | none | com.apple.Virtualization.VirtualMachine:383.6;browser:13.8;desktop application:5.3 |
| 04:31:19 | 1 | 1 | 129,572 | 90% | 1.84 | 2.86 | 04:31:49 | 6.37 | 3.53 | 0 / 43 | none | com.apple.Virtualization.VirtualMachine:388.4;browser:15.4;softwareupdated:11.8 |
| 04:31:31 | 1 | 1 | 129,480 | 90% | 1.81 | 8.64 | 04:31:49 | 6.37 | 3.53 | 0 / 43 | none | com.apple.Virtualization.VirtualMachine:388.4;browser:15.4;softwareupdated:11.8 |
| 04:31:43 | 13 | 5 | 95,587 | 66% | 5.21 | 62.98 | 04:31:49 | 6.37 | 3.53 | 0 / 43 | none | com.apple.Virtualization.VirtualMachine:388.4;browser:15.4;softwareupdated:11.8 |
| 04:32:18 | 17 | 5 | 95,966 | 67% | 7.71 | 27.14 | 04:31:49 | 6.37 | 3.53 | 0 / 43 | none | com.apple.Virtualization.VirtualMachine:388.4;browser:15.4;softwareupdated:11.8 |
| 04:32:49 | 11 | 2 | 120,337 | 83% | 2.85 | 10.37 | 04:32:49 | 11.52 | 3.70 | 1 / 26 | none | com.apple.Virtualization.VirtualMachine:374.9;browser:14.0;desktop application:2.8 |
| 04:33:16 | 20 | 7 | 106,848 | 74% | 4.89 | 28.03 | 04:32:49 | 11.52 | 3.70 | 1 / 26 | none | com.apple.Virtualization.VirtualMachine:374.9;browser:14.0;desktop application:2.8 |
| 04:34:17 | 18 | 4 | 126,045 | 87% | 2.43 | 12.73 | 04:33:50 | 9.32 | 3.70 | 1 / 43 | none | com.apple.Virtualization.VirtualMachine:379.6;browser:14.6;desktop application:5.1 |
| 04:34:48 | 13 | 5 | 109,182 | 75% | 8.03 | 46.08 | 04:34:50 | 6.86 | 3.54 | 3 / 111 | none | com.apple.Virtualization.VirtualMachine:383.1;browser:13.6;desktop application:6.7 |
| 04:35:34 | 1 | 1 | 123,841 | 85% | 2.46 | 16.00 | 04:35:50 | 6.31 | 3.65 | 2 / 0 | none | com.apple.Virtualization.VirtualMachine:368.6;browser:18.6;browser:13.9 |
| 04:35:49 | 2 | 2 | 106,665 | 73% | 8.13 | 26.75 | 04:35:50 | 6.31 | 3.65 | 2 / 0 | none | com.apple.Virtualization.VirtualMachine:368.6;browser:18.6;browser:13.9 |
| 04:36:18 | 1 | 1 | 127,348 | 88% | 2.22 | 7.29 | 04:35:50 | 6.31 | 3.65 | 2 / 0 | none | com.apple.Virtualization.VirtualMachine:368.6;browser:18.6;browser:13.9 |
| 04:36:33 | 2 | 2 | 111,140 | 76% | 4.51 | 13.95 | 04:36:51 | 5.28 | 3.51 | 1 / 77 | none | com.apple.Virtualization.VirtualMachine:370.6;browser:13.9;desktop application:8.7 |
| 04:36:48 | 2 | 2 | 108,651 | 75% | 5.21 | 26.24 | 04:36:51 | 5.28 | 3.51 | 1 / 77 | none | com.apple.Virtualization.VirtualMachine:370.6;browser:13.9;desktop application:8.7 |
| 04:37:27 | 8 | 2 | 125,607 | 86% | 2.80 | 6.05 | 04:37:51 | 5.25 | 3.57 | 0 / 24 | none | com.apple.Virtualization.VirtualMachine:386.7;browser:14.6;ReportCrash:5.8 |
| 04:38:18 | 3 | 3 | 122,007 | 84% | 4.77 | 23.81 | 04:37:51 | 5.25 | 3.57 | 0 / 24 | none | com.apple.Virtualization.VirtualMachine:386.7;browser:14.6;ReportCrash:5.8 |
| 04:38:34 | 1 | 1 | 123,720 | 85% | 4.19 | 11.39 | 04:38:52 | 4.71 | 3.54 | 2 / 52 | none | com.apple.Virtualization.VirtualMachine:393.1;browser:15.1;ReportCrash:8.7 |
| 04:39:18 | 1 | 1 | 122,323 | 84% | 3.09 | 10.30 | 04:38:52 | 4.71 | 3.54 | 2 / 52 | none | com.apple.Virtualization.VirtualMachine:393.1;browser:15.1;ReportCrash:8.7 |
| 04:39:29 | 1 | 1 | 127,732 | 88% | 2.81 | 4.96 | 04:39:52 | 5.00 | 3.35 | 3 / 54 | none | com.apple.Virtualization.VirtualMachine:378.5;browser:14.0;browser:1.7 |
| 04:39:55 | 6 | 2 | 117,153 | 81% | 5.09 | 35.07 | 04:39:52 | 5.00 | 3.35 | 3 / 54 | none | com.apple.Virtualization.VirtualMachine:378.5;browser:14.0;browser:1.7 |
| 04:40:27 | 1 | 1 | 124,024 | 85% | 2.65 | 7.74 | 04:40:52 | 6.49 | 3.55 | 1 / 55 | none | com.apple.Virtualization.VirtualMachine:385.1;photoanalysisd:56.6;browser:17.6 |
| 04:40:46 | 3 | 2 | 110,734 | 76% | 3.89 | 22.14 | 04:40:52 | 6.49 | 3.55 | 1 / 55 | none | com.apple.Virtualization.VirtualMachine:385.1;photoanalysisd:56.6;browser:17.6 |
| 04:40:59 | 1 | 1 | 116,375 | 80% | 2.78 | 13.05 | 04:40:52 | 6.49 | 3.55 | 1 / 55 | none | com.apple.Virtualization.VirtualMachine:385.1;photoanalysisd:56.6;browser:17.6 |
| 04:41:34 | 3 | 2 | 115,190 | 79% | 6.14 | 38.66 | 04:41:53 | 6.22 | 3.29 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:388.3;browser:13.3;desktop application:2.7 |
| 04:41:48 | 1 | 1 | 128,804 | 89% | 2.14 | 6.46 | 04:41:53 | 6.22 | 3.29 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:388.3;browser:13.3;desktop application:2.7 |
| 04:42:00 | 2 | 2 | 123,706 | 85% | 2.64 | 12.35 | 04:41:53 | 6.22 | 3.29 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:388.3;browser:13.3;desktop application:2.7 |
| 04:42:18 | 62 | 13 | 107,881 | 74% | 6.97 | 23.17 | 04:41:53 | 6.22 | 3.29 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:388.3;browser:13.3;desktop application:2.7 |
| 04:43:33 | 2 | 2 | 124,207 | 85% | 2.90 | 9.66 | 04:43:53 | 6.48 | 3.72 | 0 / 58 | none | com.apple.Virtualization.VirtualMachine:394.4;browser:14.2;launchd:3.0 |
| 04:43:48 | 9 | 3 | 116,874 | 80% | 4.00 | 14.53 | 04:43:53 | 6.48 | 3.72 | 0 / 58 | none | com.apple.Virtualization.VirtualMachine:394.4;browser:14.2;launchd:3.0 |
| 04:44:07 | 10 | 2 | 122,164 | 84% | 2.30 | 18.30 | 04:43:53 | 6.48 | 3.72 | 0 / 58 | none | com.apple.Virtualization.VirtualMachine:394.4;browser:14.2;launchd:3.0 |
| 04:44:36 | 1 | 1 | 128,255 | 88% | 2.65 | 6.91 | 04:44:54 | 6.26 | 3.42 | 2 / 49 | none | com.apple.Virtualization.VirtualMachine:383.5;browser:15.3;desktop application:6.2 |
| 04:44:48 | 5 | 2 | 119,851 | 83% | 5.50 | 24.19 | 04:44:54 | 6.26 | 3.42 | 2 / 49 | none | com.apple.Virtualization.VirtualMachine:383.5;browser:15.3;desktop application:6.2 |
| 04:45:18 | 1 | 1 | 117,318 | 81% | 2.94 | 5.76 | 04:44:54 | 6.26 | 3.42 | 2 / 49 | none | com.apple.Virtualization.VirtualMachine:383.5;browser:15.3;desktop application:6.2 |
| 04:45:30 | 19 | 5 | 123,242 | 85% | 2.62 | 22.91 | 04:45:54 | 5.63 | 3.30 | 1 / 8 | none | com.apple.Virtualization.VirtualMachine:381.9;browser:14.8;desktop application:11.7 |
| 04:46:32 | 3 | 3 | 117,288 | 81% | 3.15 | 21.38 | 04:46:54 | 5.23 | 3.44 | 0 / 42 | none | com.apple.Virtualization.VirtualMachine:381.8;browser:13.6;desktop application:2.9 |
| 04:46:48 | 2 | 2 | 120,795 | 83% | 4.48 | 18.18 | 04:46:54 | 5.23 | 3.44 | 0 / 42 | none | com.apple.Virtualization.VirtualMachine:381.8;browser:13.6;desktop application:2.9 |
| 04:47:00 | 1 | 1 | 125,921 | 87% | 2.81 | 3.87 | 04:46:54 | 5.23 | 3.44 | 0 / 42 | none | com.apple.Virtualization.VirtualMachine:381.8;browser:13.6;desktop application:2.9 |
| 04:48:13 | 1 | 1 | 127,119 | 88% | 3.69 | 28.54 | 04:47:55 | 7.46 | 3.31 | 4 / 90 | none | com.apple.Virtualization.VirtualMachine:384.9;browser:14.2;desktop application:3.4 |
| 04:48:34 | 1 | 1 | 127,042 | 88% | 1.66 | 20.99 | 04:48:55 | 6.60 | 3.65 | 3 / 29 | none | com.apple.Virtualization.VirtualMachine:405.1;browser:13.4;com.docker.backend:3.8 |
| 04:48:48 | 2 | 2 | 120,361 | 83% | 4.42 | 13.95 | 04:48:55 | 6.60 | 3.65 | 3 / 29 | none | com.apple.Virtualization.VirtualMachine:405.1;browser:13.4;com.docker.backend:3.8 |
| 04:49:03 | 1 | 1 | 114,748 | 79% | 2.77 | 32.13 | 04:48:55 | 6.60 | 3.65 | 3 / 29 | none | com.apple.Virtualization.VirtualMachine:405.1;browser:13.4;com.docker.backend:3.8 |
| 04:49:31 | 4 | 2 | 128,193 | 88% | 2.62 | 5.57 | 04:49:55 | 6.25 | 3.94 | 1 / 62 | none | com.apple.Virtualization.VirtualMachine:389.3;browser:13.5;ReportCrash:6.7 |
| 04:49:48 | 2 | 2 | 112,566 | 77% | 3.60 | 16.38 | 04:49:55 | 6.25 | 3.94 | 1 / 62 | none | com.apple.Virtualization.VirtualMachine:389.3;browser:13.5;ReportCrash:6.7 |
| 04:50:34 | 15 | 3 | 127,817 | 88% | 3.23 | 20.09 | 04:50:56 | 5.29 | 3.46 | 5 / 34 | none | com.apple.Virtualization.VirtualMachine:387.7;browser:15.0;ReportCrash:7.0 |
| 04:50:59 | 1 | 1 | 127,366 | 87% | 2.46 | 4.89 | 04:50:56 | 5.29 | 3.46 | 5 / 34 | none | com.apple.Virtualization.VirtualMachine:387.7;browser:15.0;ReportCrash:7.0 |
| 04:51:29 | 6 | 2 | 122,059 | 84% | 2.62 | 24.06 | 04:51:56 | 5.85 | 3.45 | 1 / 8 | none | com.apple.Virtualization.VirtualMachine:388.0;browser:17.1;browser:3.5 |
| 04:51:55 | 1 | 1 | 126,931 | 87% | 2.62 | 9.15 | 04:51:56 | 5.85 | 3.45 | 1 / 8 | none | com.apple.Virtualization.VirtualMachine:388.0;browser:17.1;browser:3.5 |
| 04:52:17 | 3 | 3 | 115,734 | 79% | 8.19 | 24.32 | 04:51:56 | 5.85 | 3.45 | 1 / 8 | none | com.apple.Virtualization.VirtualMachine:388.0;browser:17.1;browser:3.5 |
| 04:52:34 | 1 | 1 | 130,548 | 90% | 2.14 | 15.17 | 04:52:56 | 6.08 | 3.46 | 1 / 41 | none | com.apple.Virtualization.VirtualMachine:376.8;browser:13.7;locationd:1.8 |
| 04:52:48 | 2 | 2 | 120,400 | 83% | 4.99 | 20.61 | 04:52:56 | 6.08 | 3.46 | 1 / 41 | none | com.apple.Virtualization.VirtualMachine:376.8;browser:13.7;locationd:1.8 |
| 04:53:01 | 16 | 6 | 122,072 | 84% | 3.62 | 23.42 | 04:52:56 | 6.08 | 3.46 | 1 / 41 | none | com.apple.Virtualization.VirtualMachine:376.8;browser:13.7;locationd:1.8 |
| 04:53:32 | 3 | 2 | 123,551 | 85% | 4.42 | 16.64 | 04:53:57 | 6.17 | 3.22 | 3 / 58 | none | com.apple.Virtualization.VirtualMachine:393.7;browser:13.4;com.docker.backend:1.7 |
| 04:54:00 | 1 | 1 | 121,656 | 83% | 5.41 | 23.55 | 04:53:57 | 6.17 | 3.22 | 3 / 58 | none | com.apple.Virtualization.VirtualMachine:393.7;browser:13.4;com.docker.backend:1.7 |
| 04:54:48 | 3 | 2 | 121,552 | 83% | 5.79 | 35.58 | 04:54:57 | 6.04 | 3.28 | 0 / 87 | none | com.apple.Virtualization.VirtualMachine:380.3;browser:14.2;browser:2.8 |
| 04:55:18 | 1 | 1 | 123,824 | 84% | 2.93 | 18.18 | 04:54:57 | 6.04 | 3.28 | 0 / 87 | none | com.apple.Virtualization.VirtualMachine:380.3;browser:14.2;browser:2.8 |
| 04:55:35 | 1 | 1 | 124,179 | 84% | 2.75 | 52.48 | 04:55:57 | 6.08 | 3.75 | 0 / 28 | none | com.apple.Virtualization.VirtualMachine:390.4;browser:13.2;browser:4.8 |
| 04:56:00 | 1 | 1 | 128,692 | 87% | 2.32 | 3.79 | 04:55:57 | 6.08 | 3.75 | 0 / 28 | none | com.apple.Virtualization.VirtualMachine:390.4;browser:13.2;browser:4.8 |
| 04:56:33 | 2 | 2 | 131,567 | 89% | 2.19 | 9.15 | 04:56:58 | 5.38 | 3.15 | 3 / 48 | none | com.apple.Virtualization.VirtualMachine:386.8;browser:14.1;ReportCrash:3.0 |
| 04:56:48 | 1 | 1 | 131,486 | 89% | 2.40 | 4.01 | 04:56:58 | 5.38 | 3.15 | 3 / 48 | none | com.apple.Virtualization.VirtualMachine:386.8;browser:14.1;ReportCrash:3.0 |
| 04:57:16 | 3 | 2 | 122,035 | 83% | 2.73 | 20.35 | 04:56:58 | 5.38 | 3.15 | 3 / 48 | none | com.apple.Virtualization.VirtualMachine:386.8;browser:14.1;ReportCrash:3.0 |
| 04:57:33 | 2 | 2 | 114,817 | 78% | 4.25 | 12.03 | 04:57:58 | 5.88 | 3.38 | 0 / 37 | none | com.apple.Virtualization.VirtualMachine:382.2;mediaanalysisd:74.2;browser:17.8 |
| 04:57:48 | 29 | 5 | 122,240 | 83% | 2.65 | 19.20 | 04:57:58 | 5.88 | 3.38 | 0 / 37 | none | com.apple.Virtualization.VirtualMachine:382.2;mediaanalysisd:74.2;browser:17.8 |
| 04:58:38 | 19 | 4 | 118,174 | 80% | 8.89 | 24.19 | 04:58:59 | 10.51 | 3.05 | 0 / 39 | none | com.apple.Virtualization.VirtualMachine:400.4;browser:14.8;ReportCrash:4.0 |
| 04:59:18 | 1 | 1 | 130,291 | 88% | 2.72 | 11.78 | 04:58:59 | 10.51 | 3.05 | 0 / 39 | none | com.apple.Virtualization.VirtualMachine:400.4;browser:14.8;ReportCrash:4.0 |
| 04:59:34 | 1 | 1 | 129,506 | 90% | 2.65 | 16.89 | 04:59:59 | 8.61 | 3.20 | 4 / 11 | none | com.apple.Virtualization.VirtualMachine:381.6;browser:13.0;ReportCrash:2.5 |
| 04:59:46 | 1 | 1 | 129,513 | 90% | 3.01 | 36.61 | 04:59:59 | 8.61 | 3.20 | 4 / 11 | none | com.apple.Virtualization.VirtualMachine:381.6;browser:13.0;ReportCrash:2.5 |
| 05:00:32 | 3 | 2 | 124,733 | 86% | 3.28 | 33.28 | 05:00:59 | 7.86 | 3.29 | 2 / 2 | none | com.apple.Virtualization.VirtualMachine:380.7;browser:13.1;browser:2.2 |
| 05:01:22 | 1 | 1 | 119,381 | 83% | 4.00 | 19.45 | 05:00:59 | 7.86 | 3.29 | 2 / 2 | none | com.apple.Virtualization.VirtualMachine:380.7;browser:13.1;browser:2.2 |
| 05:01:34 | 1 | 1 | 122,086 | 84% | 2.24 | 16.77 | 05:02:00 | 6.88 | 3.30 | 0 / 27 | none | com.apple.Virtualization.VirtualMachine:388.8;browser:12.9;desktop application:7.9 |
| 05:02:01 | 12 | 4 | 124,840 | 86% | 3.65 | 25.98 | 05:02:00 | 6.88 | 3.30 | 0 / 27 | none | com.apple.Virtualization.VirtualMachine:388.8;browser:12.9;desktop application:7.9 |
| 05:02:34 | 4 | 2 | 125,275 | 87% | 2.43 | 22.66 | 05:03:00 | 5.64 | 3.23 | 0 / 86 | none | com.apple.Virtualization.VirtualMachine:383.7;browser:11.9;desktop application:3.3 |
| 05:02:48 | 1 | 1 | 120,114 | 83% | 4.42 | 11.58 | 05:03:00 | 5.64 | 3.23 | 0 / 86 | none | com.apple.Virtualization.VirtualMachine:383.7;browser:11.9;desktop application:3.3 |
| 05:02:59 | 4 | 2 | 125,927 | 87% | 5.47 | 19.84 | 05:03:00 | 5.64 | 3.23 | 0 / 86 | none | com.apple.Virtualization.VirtualMachine:383.7;browser:11.9;desktop application:3.3 |
| 05:03:16 | 1 | 1 | 128,953 | 89% | 2.86 | 26.75 | 05:03:00 | 5.64 | 3.23 | 0 / 86 | none | com.apple.Virtualization.VirtualMachine:383.7;browser:11.9;desktop application:3.3 |
| 05:03:48 | 6 | 3 | 113,754 | 79% | 7.62 | 30.85 | 05:04:00 | 5.51 | 3.01 | 0 / 33 | none | com.apple.Virtualization.VirtualMachine:387.8;browser:13.1;browser:1.7 |
| 05:04:34 | 15 | 3 | 127,928 | 88% | 2.81 | 16.77 | 05:05:01 | 6.00 | 2.77 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:396.3;browser:14.5;desktop application:7.0 |
| 05:05:00 | 2 | 2 | 123,488 | 85% | 3.49 | 9.54 | 05:05:01 | 6.00 | 2.77 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:396.3;browser:14.5;desktop application:7.0 |
| 05:05:18 | 11 | 2 | 105,912 | 73% | 3.55 | 63.23 | 05:05:01 | 6.00 | 2.77 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:396.3;browser:14.5;desktop application:7.0 |
| 05:05:48 | 1 | 1 | 127,938 | 88% | 2.33 | 7.33 | 05:06:01 | 5.26 | 3.49 | 0 / 55 | none | com.apple.Virtualization.VirtualMachine:378.8;browser:12.8;browser:6.1 |
| 05:05:59 | 2 | 2 | 129,930 | 89% | 2.32 | 4.19 | 05:06:01 | 5.26 | 3.49 | 0 / 55 | none | com.apple.Virtualization.VirtualMachine:378.8;browser:12.8;browser:6.1 |
| 05:06:17 | 7 | 4 | 114,366 | 79% | 4.29 | 23.17 | 05:06:01 | 5.26 | 3.49 | 0 / 55 | none | com.apple.Virtualization.VirtualMachine:378.8;browser:12.8;browser:6.1 |
| 05:06:42 | 7 | 2 | 129,229 | 89% | 2.58 | 22.66 | 05:07:01 | 5.79 | 3.41 | 0 / 4 | none | com.apple.Virtualization.VirtualMachine:390.6;browser:12.9;desktop application:2.1 |
| 05:07:01 | 4 | 2 | 120,385 | 83% | 2.54 | 13.38 | 05:07:01 | 5.79 | 3.41 | 0 / 4 | none | com.apple.Virtualization.VirtualMachine:390.6;browser:12.9;desktop application:2.1 |
| 05:07:18 | 1 | 1 | 129,411 | 89% | 2.24 | 4.77 | 05:07:01 | 5.79 | 3.41 | 0 / 4 | none | com.apple.Virtualization.VirtualMachine:390.6;browser:12.9;desktop application:2.1 |
| 05:07:34 | 1 | 1 | 125,649 | 86% | 2.91 | 6.08 | 05:08:02 | 4.98 | 4.00 | 1 / 10 | none | com.apple.Virtualization.VirtualMachine:388.2;browser:49.4;browser:14.6 |
| 05:07:48 | 13 | 4 | 109,013 | 75% | 4.67 | 17.15 | 05:08:02 | 4.98 | 4.00 | 1 / 10 | none | com.apple.Virtualization.VirtualMachine:388.2;browser:49.4;browser:14.6 |
| 05:08:16 | 1 | 1 | 129,748 | 89% | 1.73 | 25.98 | 05:08:02 | 4.98 | 4.00 | 1 / 10 | none | com.apple.Virtualization.VirtualMachine:388.2;browser:49.4;browser:14.6 |
| 05:08:35 | 1 | 1 | 127,638 | 88% | 2.32 | 7.29 | 05:09:02 | 5.61 | 3.42 | 1 / 1 | none | com.apple.Virtualization.VirtualMachine:375.3;browser:14.0;ReportCrash:2.2 |
| 05:08:48 | 8 | 3 | 109,756 | 76% | 5.15 | 31.36 | 05:09:02 | 5.61 | 3.42 | 1 / 1 | none | com.apple.Virtualization.VirtualMachine:375.3;browser:14.0;ReportCrash:2.2 |
| 05:10:11 | 1 | 1 | 118,559 | 82% | 2.90 | 24.45 | 05:10:02 | 5.39 | 3.07 | 0 / 2 | none | com.apple.Virtualization.VirtualMachine:381.0;browser:13.7;ReportCrash:2.9 |
| 05:10:30 | 5 | 2 | 123,461 | 85% | 3.17 | 41.47 | 05:10:02 | 5.39 | 3.07 | 0 / 2 | none | com.apple.Virtualization.VirtualMachine:381.0;browser:13.7;ReportCrash:2.9 |
| 05:10:48 | 2 | 2 | 125,016 | 86% | 2.93 | 24.06 | 05:11:03 | 5.40 | 3.25 | 0 / 13 | none | com.apple.Virtualization.VirtualMachine:393.0;mediaanalysisd:70.1;browser:17.0 |
| 05:11:00 | 1 | 1 | 126,880 | 88% | 2.17 | 2.67 | 05:11:03 | 5.40 | 3.25 | 0 / 13 | none | com.apple.Virtualization.VirtualMachine:393.0;mediaanalysisd:70.1;browser:17.0 |
| 05:11:15 | 1 | 1 | 121,200 | 84% | 3.54 | 16.38 | 05:11:03 | 5.40 | 3.25 | 0 / 13 | none | com.apple.Virtualization.VirtualMachine:393.0;mediaanalysisd:70.1;browser:17.0 |
| 05:11:34 | 1 | 1 | 120,018 | 83% | 3.33 | 14.91 | 05:12:03 | 5.56 | 3.75 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:383.8;browser:13.8;ReportCrash:7.0 |
| 05:11:49 | 1 | 1 | 123,580 | 85% | 2.81 | 8.45 | 05:12:03 | 5.56 | 3.75 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:383.8;browser:13.8;ReportCrash:7.0 |
| 05:12:04 | 2 | 2 | 119,389 | 82% | 7.93 | 20.09 | 05:12:03 | 5.56 | 3.75 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:383.8;browser:13.8;ReportCrash:7.0 |
| 05:12:22 | 1 | 1 | 123,730 | 85% | 3.89 | 19.58 | 05:12:03 | 5.56 | 3.75 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:383.8;browser:13.8;ReportCrash:7.0 |
| 05:12:33 | 2 | 2 | 120,896 | 83% | 3.44 | 18.43 | 05:13:04 | 5.32 | 3.27 | 1 / 5 | none | com.apple.Virtualization.VirtualMachine:390.8;browser:14.5;ReportCrash:4.5 |
| 05:12:56 | 21 | 4 | 105,993 | 73% | 5.79 | 34.05 | 05:13:04 | 5.32 | 3.27 | 1 / 5 | none | com.apple.Virtualization.VirtualMachine:390.8;browser:14.5;ReportCrash:4.5 |
| 05:13:32 | 1 | 1 | 120,683 | 83% | 6.33 | 23.04 | 05:13:04 | 5.32 | 3.27 | 1 / 5 | none | com.apple.Virtualization.VirtualMachine:390.8;browser:14.5;ReportCrash:4.5 |
| 05:13:46 | 4 | 2 | 124,846 | 86% | 3.39 | 20.09 | 05:14:04 | 5.63 | 3.36 | 0 / 7 | none | com.apple.Virtualization.VirtualMachine:392.9;browser:14.6;ReportCrash:3.9 |
| 05:14:04 | 1 | 1 | 127,803 | 88% | 2.35 | 6.97 | 05:14:04 | 5.63 | 3.36 | 0 / 7 | none | com.apple.Virtualization.VirtualMachine:392.9;browser:14.6;ReportCrash:3.9 |
| 05:14:34 | 3 | 2 | 120,554 | 83% | 4.96 | 17.92 | 05:15:04 | 5.65 | 3.13 | 0 / 2 | none | com.apple.Virtualization.VirtualMachine:392.1;browser:14.0;com.docker.backend:2.2 |
| 05:14:59 | 1 | 1 | 129,240 | 89% | 1.97 | 11.71 | 05:15:04 | 5.65 | 3.13 | 0 / 2 | none | com.apple.Virtualization.VirtualMachine:392.1;browser:14.0;com.docker.backend:2.2 |
| 05:15:18 | 17 | 3 | 128,025 | 88% | 3.98 | 24.57 | 05:15:04 | 5.65 | 3.13 | 0 / 2 | none | com.apple.Virtualization.VirtualMachine:392.1;browser:14.0;com.docker.backend:2.2 |
| 05:15:48 | 1 | 1 | 125,558 | 86% | 3.09 | 11.71 | 05:16:05 | 5.43 | 3.41 | 0 / 1 | none | com.apple.Virtualization.VirtualMachine:366.8;browser:18.2;browser:4.5 |
| 05:16:04 | 9 | 2 | 111,599 | 77% | 7.62 | 30.34 | 05:16:05 | 5.43 | 3.41 | 0 / 1 | none | com.apple.Virtualization.VirtualMachine:366.8;browser:18.2;browser:4.5 |
| 05:16:34 | 1 | 1 | 122,520 | 84% | 3.46 | 11.26 | 05:16:05 | 5.43 | 3.41 | 0 / 1 | none | com.apple.Virtualization.VirtualMachine:366.8;browser:18.2;browser:4.5 |
| 05:16:48 | 2 | 2 | 124,306 | 85% | 3.01 | 7.29 | 05:17:05 | 6.05 | 3.16 | 4 / 1 | none | com.apple.Virtualization.VirtualMachine:386.2;browser:13.6;desktop application:6.4 |
| 05:17:00 | 5 | 3 | 120,716 | 83% | 2.72 | 34.30 | 05:17:05 | 6.05 | 3.16 | 4 / 1 | none | com.apple.Virtualization.VirtualMachine:386.2;browser:13.6;desktop application:6.4 |
| 05:17:34 | 1 | 1 | 125,998 | 87% | 2.86 | 10.43 | 05:17:05 | 6.05 | 3.16 | 4 / 1 | none | com.apple.Virtualization.VirtualMachine:386.2;browser:13.6;desktop application:6.4 |
| 05:17:52 | 9 | 2 | 120,037 | 82% | 8.10 | 19.71 | 05:18:05 | 5.61 | 3.31 | 0 / 5 | none | com.apple.Virtualization.VirtualMachine:376.7;browser:14.1;desktop application:2.8 |
| 05:18:11 | 9 | 3 | 127,615 | 88% | 3.57 | 12.73 | 05:18:05 | 5.61 | 3.31 | 0 / 5 | none | com.apple.Virtualization.VirtualMachine:376.7;browser:14.1;desktop application:2.8 |
| 05:18:34 | 1 | 1 | 122,505 | 84% | 3.94 | 9.34 | 05:18:05 | 5.61 | 3.31 | 0 / 5 | none | com.apple.Virtualization.VirtualMachine:376.7;browser:14.1;desktop application:2.8 |
| 05:18:48 | 2 | 2 | 118,242 | 81% | 3.87 | 14.72 | 05:19:06 | 5.99 | 3.35 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:373.3;browser:15.1;browser:1.8 |
| 05:19:04 | 1 | 1 | 124,858 | 86% | 2.61 | 19.58 | 05:19:06 | 5.99 | 3.35 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:373.3;browser:15.1;browser:1.8 |
| 05:19:33 | 6 | 3 | 118,090 | 81% | 3.69 | 38.14 | 05:19:06 | 5.99 | 3.35 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:373.3;browser:15.1;browser:1.8 |
| 05:20:18 | 6 | 2 | 108,289 | 74% | 6.69 | 29.05 | 05:20:06 | 5.76 | 4.12 | 0 / 1 | none | com.apple.Virtualization.VirtualMachine:397.3;browser:14.8;com.docker.backend:2.4 |
| 05:20:34 | 1 | 1 | 129,201 | 89% | 3.20 | 7.78 | 05:20:06 | 5.76 | 4.12 | 0 / 1 | none | com.apple.Virtualization.VirtualMachine:397.3;browser:14.8;com.docker.backend:2.4 |
| 05:20:48 | 2 | 2 | 128,771 | 88% | 2.10 | 11.39 | 05:21:07 | 5.58 | 3.88 | 0 / 1 | none | com.apple.Virtualization.VirtualMachine:375.8;browser:14.7;WindowServer:2.2 |
| 05:21:00 | 20 | 4 | 121,853 | 84% | 4.32 | 36.09 | 05:21:07 | 5.58 | 3.88 | 0 / 1 | none | com.apple.Virtualization.VirtualMachine:375.8;browser:14.7;WindowServer:2.2 |
| 05:21:38 | 1 | 1 | 127,315 | 87% | 3.47 | 7.10 | 05:22:07 | 5.87 | 3.51 | 0 / 3 | none | com.apple.Virtualization.VirtualMachine:391.0;browser:15.0;ReportCrash:1.8 |
| 05:21:59 | 1 | 1 | 122,039 | 84% | 2.24 | 17.66 | 05:22:07 | 5.87 | 3.51 | 0 / 3 | none | com.apple.Virtualization.VirtualMachine:391.0;browser:15.0;ReportCrash:1.8 |
| 05:22:19 | 1 | 1 | 126,156 | 87% | 2.65 | 5.47 | 05:22:07 | 5.87 | 3.51 | 0 / 3 | none | com.apple.Virtualization.VirtualMachine:391.0;browser:15.0;ReportCrash:1.8 |
| 05:22:34 | 31 | 6 | 105,703 | 73% | 7.26 | 33.79 | 05:22:07 | 5.87 | 3.51 | 0 / 3 | none | com.apple.Virtualization.VirtualMachine:391.0;browser:15.0;ReportCrash:1.8 |
| 05:23:16 | 4 | 2 | 123,671 | 85% | 2.94 | 11.07 | 05:23:07 | 5.37 | 3.87 | 1 / 0 | none | com.apple.Virtualization.VirtualMachine:401.4;browser:13.6;desktop application:3.0 |
| 05:23:39 | 11 | 2 | 118,242 | 81% | 3.47 | 25.86 | 05:24:08 | 5.41 | 3.39 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:390.6;browser:13.3;ReportCrash:4.5 |
| 05:24:04 | 1 | 1 | 126,222 | 87% | 4.86 | 6.50 | 05:24:08 | 5.41 | 3.39 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:390.6;browser:13.3;ReportCrash:4.5 |
| 05:24:19 | 1 | 1 | 120,852 | 83% | 2.53 | 9.15 | 05:24:08 | 5.41 | 3.39 | 0 / 0 | none | com.apple.Virtualization.VirtualMachine:390.6;browser:13.3;ReportCrash:4.5 |

Host samples: 123; macOS load lowest 3.59, median 5.61, highest 11.52; VM load lowest 2.19, median 3.32, highest 4.12.

