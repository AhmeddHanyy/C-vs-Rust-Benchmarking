# Single Producer Single Consumer Benchmarking

This repository contains benchmarking results comparing **C** and **Rust** implementations of a Single Producer Single Consumer (SPSC) queue.  
The metrics measured include **elapsed time** and **throughput** (messages per second) over multiple trials.

---

## C Implementation

| Trial | Elapsed Time | Throughput          |
|-------|--------------|------------------|
| 1     | 0.320 sec    | 52,402,949 msgs/sec |
| 2     | 0.444 sec    | 37,800,004 msgs/sec |
| 3     | 0.539 sec    | 31,150,604 msgs/sec |
| 4     | 0.541 sec    | 30,989,404 msgs/sec |
| 5     | 0.329 sec    | 50,962,810 msgs/sec |
| 6     | 0.558 sec    | 30,091,504 msgs/sec |
| 7     | 0.354 sec    | 47,396,715 msgs/sec |
| 8     | 0.579 sec    | 28,955,623 msgs/sec |
| **Average** | **0.458 sec** | **38,718,702 msgs/sec** |

---

## Rust Implementation

| Trial | Elapsed Time | Throughput          |
|-------|--------------|------------------|
| 1     | 0.225 sec    | 74,712,274 msgs/sec |
| 2     | 0.082 sec    | 205,059,366 msgs/sec |
| 3     | 0.095 sec    | 176,948,797 msgs/sec |
| 4     | 0.078 sec    | 214,370,669 msgs/sec |
| 5     | 0.086 sec    | 195,537,682 msgs/sec |
| 6     | 0.136 sec    | 123,693,167 msgs/sec |
| 7     | 0.069 sec    | 242,590,851 msgs/sec |
| 8     | 0.169 sec    | 99,469,143 msgs/sec |
| **Average** | **0.118 sec** | **166,547,744 msgs/sec** |
