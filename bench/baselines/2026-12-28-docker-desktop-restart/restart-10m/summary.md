Restart time from process start to the first +PONG, seconds, median [min..max]:

| server | page cache | runs | restart s | RSS MB serving | snapshot bytes | SAVE s |
|---|---|---:|---:|---:|---:|---:|
| `shardcoredb` | cold | 3 | 5.92 [5.64..6.05] | 727 | 650,026,432 | 3.50 |
| `shardcoredb` | warm | 3 | 5.76 [5.48..5.97] | 727 | 650,026,432 | 3.50 |
| `valkey` | cold | 3 | 9.99 [9.71..10.46] | 1,063 | 390,000,102 | 3.87 |
| `valkey` | warm | 3 | 9.90 [9.90..9.99] | 1,063 | 390,000,102 | 3.87 |
