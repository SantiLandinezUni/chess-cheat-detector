# 9. Scale-up and scalability

*Draft, Santi, 5 Dec 2026. Numbering follows the master report (Part 1 = chapters 1–6, Part 2 = chapters 7–17). Every number carries an HTML comment with its source file, job log or Slurm record; in tables the source is given once per column, in the header. As in chapter 8, GB means 1024³ bytes and MB 1024² bytes unless stated otherwise.*

Chapter 8 described what we processed and whether it can be trusted. This chapter explains how: the cluster we used, how a full month passes through it, what failed, how the parser scales, how we fixed the lake's file layout, and what it all cost. Kafka and the streaming scorer also ran on the cluster; they are covered in chapter 13.

## 9.1 The IE cluster and how we used it

The IE Sci-Tech cluster is reached through an SSH gateway that leads to a login node, `rust`, used to edit files, run git and submit jobs <!-- source: cluster/README.md (The cluster) -->. The computing happens on three nodes managed by the Slurm scheduler (Table X).

*Table X. Compute nodes of the IE Sci-Tech cluster*

| Node | CPUs <!-- source: sinfo -N -o "%N %c %m %G" on rust, 5 Dec 2026 --> | Memory (GB) <!-- source: sinfo -N (MB ÷ 1024) --> | GPUs <!-- source: sinfo -N (GRES) --> | Local `/scratch` <!-- source: cluster/README.md (Storage); df lines in logs/parse-chunked-28226.out, -28559.out, -28560.out --> |
|---|---|---|---|---|
| fortran | 512 | 738 | 2 | 7 TB NVMe |
| haskell | 512 | 397 | 2 | 3.7 TB SATA |
| julia | 512 | 503 | 1 | 3.5 TB NVMe |

The nodes are large but shared, and Slurm enforces each user's share. Partitions set the maximum run time: 7 days on `cpu` (the default), 3 days on `gpu` and 8 hours on `interactive` <!-- source: sinfo; scontrol show partition -->. Each user may hold at most 128 CPUs across all running jobs <!-- source: sacctmgr show qos normal (MaxTRESPU cpu=128) -->, a quarter of one node. Since 20 November the login node is limited too, to 8 GB of memory per user and 30 minutes of CPU time per process <!-- source: CLAUDE.md (Cluster rules); systemctl show user slice on rust: MemoryMax=8589934592 -->, so even a quick look at a Parquet file has to run as a short `interactive` job. We used no GPUs.

Home folders sit on a shared network drive (NFS on a ZFS share) that every node sees <!-- source: findmnt -T /home on rust (fstype nfs); docs/partition_compaction_proposal.md (Decision) -->; the code, the downloaded dumps and the Parquet lake live there. Each node also has a fast local `/scratch` disk that no other machine can see. Our jobs use it only for temporary files, and a shell `trap` deletes them when the job ends, including when it fails <!-- source: cluster/parse_chunked.sbatch (cleanup trap); "removed /scratch/… exit_status=1" in logs/parse-chunked-28202.out -->.

There are no permanent services: no HDFS, no YARN, no database server. Everything we need therefore runs inside a job. Spark runs as `local[N]`, a single JVM with N worker threads, where N is the job's CPU allocation. Kafka is likewise started and removed within one job (chapter 13).

**Why one large node instead of multi-node Spark.** A multi-node Spark cluster would have to be started inside a multi-node Slurm allocation, with shuffles crossing the network and NFS as the only shared storage. It would also gain us nothing, because our 128-CPU cap fits four times into a single node. On one node, shuffles stay in memory and on local disk. The price is a ceiling of one node (section 9.7).

**How the team worked.** Only one of the five team members had a cluster account. The others developed their steps on their laptops on the Part 1 sample, which has the same schemas as the full data, and each wrote an `sbatch` file for their step. After review and merge, the jobs were submitted on the full data in a daily run, and the results went back to the group <!-- source: TEAM_TASKS_PART2.md (How we work) -->. Moving from laptop to cluster changes only the configuration file, never the code.

## 9.2 Processing a full month

A monthly dump arrives as one `.pgn.zst` file of about 28 GB <!-- source: chapter 8, Table X (docs/validation_results/data_at_scale_by_month.csv) -->. Hadoop cannot split a zstd stream, so Spark could only read it with a single task. Decompressed, a month is 194 to 206 GB of PGN <!-- source: computed, sum of "chunk N: … GB decompressed" in logs/parse-chunked-28226.out, -28559.out, -28560.out (decimal GB × 10⁹ ÷ 1024³) -->, and we did not want to keep about 200 GB of text per month on the shared home without the admins' answer on storage; decompressing chunk by chunk to the node's fast local disk also avoids reading the whole month over the network.

`parse_chunked.sbatch` therefore streams the dump through `zstd -dc` onto the node's `/scratch` in chunks of 20 × 10⁹ bytes (18.6 GB), each cut at a game boundary <!-- source: src/ingestion/parse_chunked.py (chunk_bytes = chunk_gb × 1e9); config/cluster.yaml (chunk_gb: 20) -->. Spark parses one chunk at a time on all 64 cores into a staging copy of the month, and each chunk is deleted before the next is decompressed <!-- source: cluster/README.md (Parsing a full month) -->. Decompressing a chunk takes 30–32 s; parsing it takes 458–584 s <!-- source: "decompressed in … s" and "end: read and parse" lines in logs/parse-chunked-28226.out, -28559.out, -28560.out -->. At the end the month is swapped into the lake and `restricted/identity` is rebuilt once from all months. If the job fails, the lake keeps that month's previous data. Since the fix in section 9.5, the job also compacts the month before the swap. Table X gives the three production runs.

*Table X. Full-month parse runs (64 CPUs, 256 GB per job)*

| Month | Job <!-- source: sacct -j 28560,28559,28226 --> | Node <!-- source: sacct (NodeList) --> | Chunks <!-- source: "month=… chunks=…" line in logs/parse-chunked-<job>.out --> | Parse step (s) <!-- source: "parse_chunked took … s" in logs/parse-chunked-<job>.out --> | Quality checks (s) <!-- source: "checks took … s", same logs --> | Elapsed (h:mm:ss) <!-- source: sacct (Elapsed) --> | Peak `/scratch` (GB) <!-- source: "peak /scratch use … bytes" in the same logs, ÷ 1024³ --> | MaxRSS (GB) <!-- source: sacct (MaxRSS of the batch step, KiB ÷ 1024²) --> |
|---|---|---|---|---|---|---|---|---|
| Aug 2026 | 28560 | julia | 11 | 8,117 | 973 | 2:31:32 | 113.9 | 198.2 |
| Sep 2026 | 28559 | haskell | 11 | 6,549 | 1,104 | 2:07:34 | 110.2 | 199.0 |
| Oct 2026 | 28226 | fortran | 12 | 6,623 | 691 | 2:01:56 | 123.2 | 203.1 |

Each month took about two to two and a half hours; October's parse step handled about 14,400 games per second <!-- source: computed, 95,395,628 games (chapter 8) ÷ 6,623 s -->. Peak `/scratch` use stayed far below the decompressed month: one chunk is 18.6 GB, and most of the rest is Spark's temporary shuffle and spill files, which also go to `/scratch`.

The nodes are not equal. August, on julia, took about 25 minutes longer than September on haskell, for a similar number of games <!-- source: computed from Table X (parse step 8,117 − 6,549 s) -->. Parsing the first chunk took 584.3 s on julia, 473.6 s on haskell and 458.5 s on fortran <!-- source: first "end: read and parse" line in logs/parse-chunked-28560.out, -28559.out, -28226.out -->. Runtimes are therefore only comparable on the same node, which matters in section 9.4.

## 9.3 The memory failure and its fix

The first full-month run (job 28202, 64 CPUs, 128 GB) failed after 37 minutes <!-- source: sacct -j 28202 (ReqMem 128G, Elapsed 00:37:28, FAILED) -->. Following our default at the time, it gave the Spark JVM 75% of the job's memory as heap, 96 GB <!-- source: logs/parse-chunked-28202.out (driver_memory=98304m) -->. The first chunk ran normally. In the second, writing the moves took 1,130.3 s instead of 79.8 s, and then a task failed with "Connection reset" while reading from its Python worker, meaning the worker process had ended <!-- source: logs/parse-chunked-28202.out ("end: write moves" lines; "Lost task 56.0 … SocketException: Connection reset") -->.

The cause is how the parser runs. It calls python-chess inside Spark's `mapPartitions`, so each of the 64 task slots has its own Python worker, outside the JVM, and Slurm counts the JVM and all 64 workers against one limit. With 96 GB taken by the heap, the workers shared 32 GB, half a gigabyte each. Slurm's sampled MaxRSS was 103.7 GB <!-- source: sacct -j 28202 (MaxRSS 108745060K) --> and the log shows no explicit out-of-memory message. The diagnosis therefore rests on three things: the slowdown, the lost worker, and the same input passing once the workers had more room.

The rerun (job 28226) doubled the memory to 256 GB, still with a 75% heap (192 GB), and finished with a MaxRSS of 203.1 GB <!-- source: sacct -j 28226 (MaxRSS 212926272K); logs/parse-chunked-28226.out (driver_memory=196608m) -->. The same day this became a rule for every Spark step <!-- source: git commit b5c400c, 10 Nov 2026; cluster/README.md (Running jobs) -->:

- **Python-heavy steps** (Python code inside Spark tasks) get about **50%** of the job memory as heap, leaving the other half for the N Python workers. August and September ran this way: 128 GB of heap, MaxRSS 198.2 and 199.0 GB (Table X).
- **DataFrame-only steps** (quality checks, features, baselines, compaction) work almost entirely inside the JVM and get about **75%**.

## 9.4 Strong scaling

To measure strong scaling, we parsed the same input, the first chunk of October (8,568,719 games, 566,434,998 moves), with 16, 32, 64 and 128 CPUs and 3 GB of memory per CPU, writing to a throwaway lake on `/scratch` <!-- source: docs/validation_results/parse_scaling.csv (games, moves, mem_per_cpu_gb); cluster/README.md (Strong-scaling test) -->. Speedup and efficiency are measured against the 16-CPU run, both on the parse step and on the whole job's elapsed time. Table X gives the results.

*Table X. Strong scaling of the parser on one chunk of October 2026*

| CPUs | Job | Node | Parse step (s) | Speedup | Efficiency | Elapsed (s) | Speedup (elapsed) | Efficiency (elapsed) | MaxRSS (GB) |
|---|---|---|---|---|---|---|---|---|---|
| 16 | 28561 | fortran | 2,153.3 | 1.00 | 1.00 | 2,190 | 1.00 | 1.00 | 26.4 |
| 32 | 28562 | fortran | 1,104.6 | 1.95 | 0.97 | 1,142 | 1.92 | 0.96 | 52.1 |
| 64 | 28563 | haskell | 617.0 | 3.49 | 0.87 | 672 | 3.26 | 0.81 | 89.6 |
| 128 | 28564 | julia | failed | – | – | 14,266 | – | – | 28.9 |
| 128 | 28808 | fortran | failed | – | – | 3,454 | – | – | 115.3 |

<!-- source for every column of Table X: docs/validation_results/parse_scaling.csv -->

Up to 64 CPUs the parser scales well: 32 CPUs reach an efficiency of 0.97 and 64 CPUs 0.87. Part of the drop at 64 comes from the node: that run landed on haskell, which section 9.2 showed is slower than fortran. The rest comes from the writes, which scale less well than parsing. The read-and-parse phase on its own reaches speedups of 1.98 and 3.68 <!-- source: computed from "end: read and parse" in logs/parse-scaling-16-28561.out (1,783.2 s), -32-28562.out (902.1 s), -64-28563.out (484.6 s) -->, against 1.95 and 3.49 for the whole step (Figure X).

![Strong scaling of the parser](../figures/10_parse_scaling.png)

*Figure X. Speedup of the parser against 16 CPUs on one chunk of October 2026: read-and-parse phase, whole parse step and job elapsed time; the dashed line is linear scaling. The 128-CPU point (hollow, dotted) is job 28808's read-and-parse phase; the job then failed in the write. Source: docs/validation_results/parse_scaling.csv and the job logs; script scripts/fig_parse_scaling.py.*

Both 128-CPU runs failed <!-- source: docs/validation_results/parse_scaling.csv (note column) -->:

- **Job 28564 on julia** hit its 4-hour limit. Spark start-up took 254 s (other runs: 1–13 s) and read-and-parse took 9,241 s. The games write then did not finish before the limit. MaxRSS was 29 GB of 384 GB, with no errors before the job was stopped.
- **Job 28808 on fortran** used 2 GB per CPU, because 384 GB only fits on a nearly empty node. Read-and-parse took 255 s with about 104 cores busy, 6.99 times faster than with 16 CPUs (efficiency 0.87), and the games were written in 11 s. Then the moves write stalled: 0 busy cores and a node load of about 2 for 50 minutes, MaxRSS 115 GB of 256 GB, no errors, until the 1-hour limit.

So parsing does scale to 128 cores, but twice the write never finished. The open-file and process limits are high (524,288 and 128,178), and the quiet load rules out processes stuck on the network home <!-- source: cluster/README.md (Strong-scaling test) -->. Without a thread dump of the Spark driver during the stall, we could not see what it was waiting for. **Decision:** production runs use 64 CPUs, which scaled reliably and, given enough memory, never stalled. We report 128 CPUs as a limit, and leave thread dumps at the stall (`jcmd <pid> Thread.print`) as further work.

## 9.5 Partition skew and compaction

The Part 1 feedback warned of partition skew in the Parquet lake: huge files in large partitions and many tiny files in small ones. We listed every file of `games` and `moves` and read only the Parquet footers (job 37602). The real problem was not uneven files but the number of files. Every partition of a month had the same number of files whatever its size: 704 in August and September, 739 in October, 25,764 in all <!-- source: docs/validation_results/partition_sizes_before.csv (file_count) -->. Moves partitions ranged from 23.9 MB (October correspondence) to 20,517.3 MB (August blitz), and 97% of moves files and all games files were under 32 MB <!-- source: docs/validation_results/partition_sizes_before.csv (total_mb, files_under_small_mb) -->.

The chunked parse caused it. Each chunk was written by 64 tasks, each writing one file into every time class it saw, so every partition gained up to 64 files per chunk, whether blitz or correspondence <!-- source: docs/partition_compaction_proposal.md (Cause) -->. The cost is per file: listing, opening and reading a footer over the network home. The footer scan alone took 5 minutes <!-- source: sacct -j 37602 (Elapsed 00:05:03) -->.

**The fix.** Each partition now gets `max(1, ceil(size / 128 MB))` files. Rows are spread by a hash of `game_id`, so a game's moves stay in one file, and sorted by `game_id` and ply. We compacted a copy of the lake and checked every partition's row count and checksum before swapping it in. The same step now runs inside `parse_chunked` <!-- source: docs/partition_compaction_proposal.md (Results and follow-up) -->.

The first compaction, still with snappy, cut 25,764 files to 1,048 but made the lake 20% larger. A tuning test on October blitz (job 37711) compared alternatives <!-- source: docs/validation_results/compaction_tuning.csv -->:

- **zstd instead of snappy:** files 27.3% smaller, same write and query speed.
- **Sorting by game start time:** only 1.4% smaller, and writes about 70% slower (295.9 s against 173.7 s).
- **8 MB dictionary pages:** no gain, because the IDs are random hashes.

We did not find out why the first compaction grew the lake. The sort order explains little of it, and zstd more than recovered the space. We adopted zstd for every write and compacted the lake again. Table X compares the three states.

*Table X. The Parquet lake (`games` + `moves`) before and after compaction*

| | Before (from the parse) | Compacted, snappy | Compacted, zstd (final) |
|---|---|---|---|
| Files: games / moves <!-- source: docs/validation_results/partition_compaction.csv (total, file_count) --> | 12,882 / 12,882 | 103 / 945 | 131 / 1,124 |
| Parquet data files: games / moves (MB) <!-- source: docs/validation_results/partition_compaction.csv (total, total_mb) --> | 11,682.7 / 119,846.8 | 15,191.5 / 142,445.9 | 10,030.4 / 103,215.5 |
| Both table folders on disk, `du -sb` (GB) <!-- source: docs/validation_results/partition_compaction.csv (space, games_moves_gb_apparent) --> | 129.45 | 155.15 | 111.46 |
| Count October's moves by time class, first / median of 3 runs (s) <!-- source: docs/validation_results/partition_compaction.csv (query, count_moves_by_time_class); src/quality/compact_lake.py (--runs 3) --> | 4.29 / 3.49 | 2.97 / 2.90 | 2.94 / 2.86 |
| Exact move-time percentiles, October blitz 1600–1799, first / median of 3 runs (s) <!-- source: docs/validation_results/partition_compaction.csv (query, blitz_band_move_time_p10_p50_p90) --> | 41.43 / 41.43 | 41.43 / 41.07 | 37.37 / 37.80 |
| Rows and checksums, 36 partitions <!-- source: docs/validation_results/partition_compaction.csv (rows, checksum: "same in all three states") --> | – | identical | identical |

The two size rows measure different things. The MB row adds up the Parquet data files only. The GB row is `du` over the two table folders, which also counts Spark's small non-data files and the folders themselves, so it is about 1 GB larger in every state <!-- source: computed, (11,682.7 + 119,846.8) MB ÷ 1024 = 128.45 GB against 129.45; (10,030.4 + 103,215.5) MB ÷ 1024 = 110.59 GB against 111.46 -->.

The final lake has 95% fewer files and takes 14% less space, with identical data <!-- source: computed, 1,255 / 25,764 files; 111.46 / 129.45 GB -->. Counting October's moves by time class became 18% faster (median 3.49 → 2.86 s). Each state was timed in a different job, so the percentile query's smaller change may be node noise. Timed in the same job, the snappy and zstd lakes were practically equal (2.75 against 2.86 s, 37.74 against 37.80 s), so zstd saves space without slowing reads <!-- source: docs/validation_results/partition_compaction_zstd_run.csv (query rows) -->. Deleting the snappy copy freed 43.69 GB <!-- source: docs/validation_results/partition_compaction_zstd_run.csv (net_freed_gb_apparent) -->.

## 9.6 What it cost

The business case in chapter 7 rests on real costs, which come from Slurm's accounting of every job (Table X). A core-hour is one allocated CPU for one hour, whether or not it was busy.

*Table X. Cluster use per step, all jobs up to 26 November 2026*

| Step | Jobs (failed or cancelled) | Core-hours | Share | CPU efficiency |
|---|---|---|---|---|
| Parse scaling experiment | 7 (2) | 661.9 | 43.8% | 0.045 |
| Parse, full months | 4 (1) | 467.7 | 31.0% | 0.132 |
| Lake compaction and tuning | 8 (1) | 148.9 | 9.9% | 0.692 |
| Serving exports and replays | 6 (3) | 75.8 | 5.0% | 0.569 |
| Baselines (provisional and per month) | 2 (0) | 52.0 | 3.4% | 0.688 |
| Labels (API collection and probes) | 7 (3) | 37.9 | 2.5% | 0.003 |
| Features | 1 (0) | 35.0 | 2.3% | 0.551 |
| Downloads | 3 (0) | 13.7 | 0.9% | 0.000 |
| Kafka and scorer runs | 20 (4) | 13.3 | 0.9% | 0.316 |
| Parse tests, setup, checks, exports | 33 (6) | 4.2 | 0.3% | 0.095 |
| **Total** | **91 (20)** | **1,510.5** | **100%** | **0.197** |

<!-- source for every column: docs/validation_results/cluster_usage.csv (rows grouped by step and summed; share = core_hours ÷ 1,510.5, efficiency = cpu_used_hours ÷ core_hours) -->

Much of the 1,510.5 core-hours went into learning rather than production <!-- source: docs/validation_results/cluster_usage.csv (TOTAL) -->. The scaling experiment is 43.8% of the total, and 630.0 of its 661.9 core-hours are the two failed 128-CPU runs <!-- source: computed, sacct AllocCPUS × ElapsedRaw for 28564 (507.2) and 28808 (122.8) -->. Failed or cancelled jobs together used 747.7 core-hours, 49.5% <!-- source: computed, sacct AllocCPUS × ElapsedRaw over the job_ids in docs/validation_results/cluster_usage.csv -->. **Parsing one month once** costs about 130 core-hours, from the successful October run alone <!-- source: computed, sacct -j 28226 (64 × 7,316 s = 130.1 core-hours); the 170.0 for 2026-10 in cluster_usage.csv includes failed job 28202 (40.0) -->; on the slower julia node, August cost 161.6 <!-- source: docs/validation_results/cluster_usage.csv (parse, 2026-08) -->.

The overall CPU efficiency of 0.197 (CPU time used ÷ core-hours allocated) looks poor, for four reasons:

- **Allocation is not use.** A job's cores are reserved for its whole run. While a single `zstd` process decompresses a chunk, a write waits on the network home or Spark starts up, the other cores sit idle but are still counted.
- **Some jobs wait by design.** Label collection waits on the Lichess API's rate limit (0.003), downloads on the network. Both used few cores, so they cost little.
- **Failed runs used almost nothing.** The 128-CPU runs held 128 cores while their writes stalled, 630 core-hours at near-zero use.
- **The parse figure is under-counted.** The 64-CPU scaling run recorded 10.15 CPU-hours on 11.95 core-hours for one chunk, an efficiency of 0.85 <!-- source: sacct -j 28563 (TotalCPU 10:09:07; 64 × 672 s) -->. The full-month runs parse each chunk at about the same speed (section 9.2), yet October's run recorded only 16.2 CPU-hours for twelve chunks <!-- source: sacct -j 28226 (TotalCPU 16:11:25) -->. The accounting misses most of that job's CPU time, probably the Python workers'; we did not find out why, so 0.132 is a lower bound.

## 9.7 Limitations

- **The 128-core stall is unexplained.** Parsing scaled to 128 cores, but the write stalled twice, on two nodes. Until a thread dump shows where, 64 cores is our proven limit.
- **One node only.** We chose a single node (section 9.1) and never tested Spark across several nodes, so how the pipeline behaves beyond one node is untested.
- **The lake lives on the network home.** Every lake read and write goes over NFS, shared with all other users, so its speed was not ours to control.
- **No confirmed storage location.** The admins have not confirmed where large data should live, so the 111 GB lake and the dumps sit in a home folder <!-- source: cluster/README.md (Storage) -->. Production would need agreed, backed-up storage.
- **Accounting covers one account and is partly unreliable.** Only the one cluster account's jobs are counted, and the full-month parse's CPU time is under-reported (section 9.6).

With the data parsed, checked and stored compactly, chapter 10 turns to what the pipeline computes from it: features, population baselines and anomaly scores.
