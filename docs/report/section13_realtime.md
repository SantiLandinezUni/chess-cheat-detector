# 13. Real-time scoring and load test

*Draft, Santi, 13 Dec 2026. Numbering follows the master report (Part 1 = chapters 1–6, Part 2 = chapters 7–17). Every number carries an HTML comment with its source file, job log or Slurm record; in tables the source is given once per column, in the header.*

Chapters 10 to 12 score players after the fact, from complete months. This chapter scores a game while it is played: every half-move updates a running risk score for both players. It covers the design, the scoring rule, its speed, how we made sure every game is scored exactly once, and a replay of one full day of Lichess.

## 13.1 Design

**Why streaming.** Fair-play review is most useful while an event is running: an arbiter can watch a board during the round instead of reading a report the next day (section 7.4). In a stream, each move updates the score as soon as it arrives, and past games replayed at their original pace give a realistic load test.

**Why one Kafka broker inside a Slurm job.** The cluster runs no permanent services (chapter 9), so each job starts a single Kafka 4.4.0 broker in KRaft mode, without ZooKeeper <!-- source: cluster/README.md (section 8, Kafka); commit a661cc4 -->. It runs next to its producer and scorers, on free localhost ports, with its data on the node's local `/scratch`. When the job ends, also on failure, a shell trap stops the broker and deletes its data <!-- source: cluster/kafka_job.sh (header comment, trap) -->. Every test therefore starts from an empty, known state.

Table X summarises the three topics, which the job script creates with the same number of partitions.

*Table X. Kafka topics of the streaming scorer*

| Topic <!-- source: docs/data_dictionary.md §8–9 --> | Partitions <!-- source: cluster/kafka_job.sh (PARTITIONS, default 8); docs/data_dictionary.md §8 --> | Key <!-- source: docs/data_dictionary.md §8–9 --> | One message per <!-- source: docs/data_dictionary.md §8–9 --> | Main fields <!-- source: docs/data_dictionary.md §8–9 --> |
|---|---|---|---|---|
| K1 `lichess.moves` | 8 | `game_id` | half-move | hashed `player_id`, `color`, `time_class`, `elo`, `clock`, `move_time`, `eval`, `base_seconds`, `is_last`, `timestamp` |
| K2 `lichess.scores` | 8 | `game_id` | score of one player, every 10 of their moves and at game end | running features, their z-scores, `confidence`, `risk_score`, `is_final`, `end_reason`, `rule_version` |
| K3 `lichess.scorer_state` | 8 | `game_id` | open game handed to another scorer | running statistics of both players |

Keying K1 by `game_id` sends every move of a game to the same partition, so one scorer reads each game in ply order. Each message carries all the rule needs: `time_class` and `elo` select the baseline, `base_seconds` defines "low clock", and `is_last` closes the game, so the scorer never reads the lake. Only hashed player IDs travel on any topic, and the broker has a replication factor of 1 because there is only one <!-- source: docs/data_dictionary.md §8 (K1: replication factor 1; K3: only hashed ids) -->.

## 13.2 The replay producer

Without a live Lichess producer (section 13.7), `replay_producer.py` feeds the stream: it takes the first N games of a month by start time from the lake and sends one message per half-move <!-- source: src/streaming/replay_producer.py (docstring) -->. A move is sent at

> (game start − window start + the game's cumulative move times up to this ply) / `--speed`

seconds after the replay starts, which keeps the original gaps between game starts and between moves. `--speed 100` plays 100 seconds of Lichess in one second, and `--speed 0` sends without pacing, to measure maximum throughput <!-- source: src/streaming/replay_producer.py (build_schedule, --speed) -->. The selection follows the population of the baselines: no games with a BOT, no games without moves and, by default, no correspondence games <!-- source: docs/data_dictionary.md §8 (replay selection); commit a661cc4 -->.

**The `--start` bug.** `--start` picks the beginning of the game window, for example one hour of 22 October. PySpark turns a datetime without a time zone into the node's local time, and the compute nodes run on Madrid time, two hours ahead of UTC on that date. A window meant to start at 00:00 UTC therefore started at 22:00 UTC the day before. Since 25 November, a start time without an offset is read as UTC <!-- source: commit 49ff8ee (2026-11-25); src/streaming/replay_producer.py (parse_start_utc) -->. `tests/test_replay_start.py` checks the fix, and the old behaviour, in the Madrid time zone <!-- source: tests/test_replay_start.py -->.

## 13.3 The scoring rule `timing-z-v1`

The rule is deliberately simple. For each player of each open game, the scorer keeps running statistics of the timed moves <!-- source: src/streaming/scorer.py (docstring); docs/data_dictionary.md §9 (Scoring rule) -->:

- **Three features**, with the definitions of the feature tables (chapter 10): the coefficient of variation of the move times (`move_time_cv`), the share of moves under 2 seconds, and the coefficient of variation when the clock is below 10% of the base time.
- **A robust z-score** of each against the game-level baseline of the player's rating band × time class (table L10, chapter 10): z = (x − median) / (IQR / 1.349), using the standard deviation when the IQR is 0. A feature is scored only after 10 timed moves (5 on a low clock), and only against cells with at least 30 player-games <!-- source: src/streaming/scorer.py (MIN_TIMED = 10, MIN_LOW_CLOCK = 5, MIN_CELL_GAMES = 30, IQR_TO_SD = 1.349) -->.
- **Only the suspicious direction counts.** Low values are suspicious for all three: very even timing, also under time pressure, and few instant moves (relaying an engine makes even obvious moves take time). Each term is min(5, max(0, −z)) <!-- source: src/streaming/scorer.py (Z_CAP = 5.0) -->.
- **The risk score** is the mean of the available terms multiplied by a confidence, n / (n + 20), where n is the number of timed moves: 0.33 after 10 moves, 0.67 after 40 <!-- source: src/streaming/scorer.py (CONFIDENCE_K = 20) -->.

Scores are emitted every 10 moves of a player and for both players when the game ends <!-- source: src/streaming/scorer.py (DEFAULT_EMIT_EVERY = 10) -->. A score of 1.0 or more is shown as *high risk* <!-- source: config/serving.yaml (high_risk_threshold: 1.0) -->. We call these **risk-score tiers** (*not scored*, *normal*, *high risk*), to keep them apart from the probability tiers of chapter 12's model. The score is a ranking for human review, not a probability and not a label.

**Provisional and final baselines.** Until 25 November the scorer used provisional baselines, computed on 13 November; since then it reads the final L10 table <!-- source: docs/data_dictionary.md §9 (L12, Baselines the scorer reads) -->. We scored the same 60,000 games with both. Over the 115,620 scored player-games, the two scores have a Pearson correlation of 0.999999 and a mean absolute difference of 0.00006. The largest difference is 0.0037, and not one player-game changes risk-score tier: 733 are high risk with either table <!-- source: docs/validation_results/scorer_baselines_comparison.csv (player_game, all: scored_both, pearson_r, mean_abs_diff, max_abs_diff, tier_changes, high_a, high_b) -->. Results obtained with the provisional baselines, such as job 32798 (section 13.5), therefore stand.

## 13.4 Throughput and latency

All tests ran on fortran, with broker, producer and consumers in one job <!-- source: sacct -j 28524,28525,28533,29064,38020 (NodeList fortran) -->. Latency is measured from the producer's send time to the moment a consumer receives the move or a scorer emits a score; both clocks are on the same node <!-- source: src/streaming/scorer.py (docstring, Latency) -->.

**First test.** Replaying 1,000 games of October at 100× speed sent 68,054 moves. They arrived with a median latency of 6 ms and a 99th percentile of 8 ms <!-- source: logs/streaming/consumer-speed100-28524.json (messages, p50_ms, p99_ms) -->. Without pacing, 1,326,035 moves passed through the broker at 570,999.5 per second, with a 99th percentile of 36 ms <!-- source: logs/streaming/consumer-nopacing-28525.json (messages, msg_s, p99_ms) -->. Kafka's own producer benchmark gives the broker's ceiling on this node: 1,055,297.6 records per second (192.22 MB/s), for 5 million records of 191 bytes, each acknowledged by the broker <!-- source: logs/kafka-perftest.out (job 28526: kafka-producer-perf-test.sh, acks=all) -->. That is 1.6 to 1.9 times the rate of our own replay producer <!-- source: computed, 1,055,297.6 / 660,764.5 and / 569,945.3 (highest and lowest producer_msg_s in consumer_scaling.csv and scorer_scaling_final.csv) -->, so the broker is not the bottleneck.

**Consumer scaling.** Does reading the stream limit throughput? The same 60,000 games were read by 1, 2, 4 and 8 consumers in one group, which either only counted the messages or also parsed every JSON value, as a scorer must (Table X) <!-- source: docs/validation_results/consumer_scaling.csv (games, consumers, decode_values); cluster/README.md (Consumer scaling) -->.

*Table X. Consumer group throughput without pacing (job 28533, 60,000 games, 3,986,438 moves, 8 partitions)*

| Consumers <!-- source: docs/validation_results/consumer_scaling.csv (consumers) --> | Count only: moves/s <!-- source: docs/validation_results/consumer_scaling.csv (consumer_msg_s, decode_values False) --> | Count only: latency p99 (ms) <!-- source: docs/validation_results/consumer_scaling.csv (latency_p99_ms, decode_values False) --> | Parse JSON: moves/s <!-- source: docs/validation_results/consumer_scaling.csv (consumer_msg_s, decode_values True) --> | Parse JSON: latency p99 (ms) <!-- source: docs/validation_results/consumer_scaling.csv (latency_p99_ms, decode_values True) --> |
|---|---|---|---|---|
| 1 | 664,074.3 | 18 | 323,207.2 | 6,353 |
| 2 | 583,153.6 | 10 | 603,000.8 | 30 |
| 4 | 632,165.9 | 9 | 589,535.3 | 9 |
| 8 | 633,572.5 | 7 | 612,450.1 | 8 |

A single consumer that only counts keeps up with the producer, which sent between 580,991 and 660,764 messages per second in these runs <!-- source: docs/validation_results/consumer_scaling.csv (producer_msg_s) -->. Parsing JSON halves the rate of a single consumer, and the backlog pushes its 99th-percentile latency to 6.4 s <!-- source: docs/validation_results/consumer_scaling.csv (consumers 1, decode_values True: latency_p99_ms 6,353) -->. Two consumers keep up again; beyond that, the numbers reflect the producer's speed.

**Scorer scaling.** Scoring costs more than parsing. Table X gives the final scaling test, run after the exactly-once fix of section 13.5 and with the final baselines. Every run scored each game exactly once, with no duplicate rows, no move read twice and a lag of 0 at the stop <!-- source: docs/validation_results/scorer_scaling_final.csv (games_scored, duplicate_rows, reread_messages, lag_at_stop) -->.

*Table X. Scorer group throughput and score latency (job 38020, October 2026, final baselines)*

| Replay <!-- source: docs/validation_results/scorer_scaling_final.csv (speed, games, messages) --> | Scorers <!-- source: docs/validation_results/scorer_scaling_final.csv (consumers) --> | Moves/s scored <!-- source: docs/validation_results/scorer_scaling_final.csv (scorer_msg_s) --> | Producer msg/s <!-- source: docs/validation_results/scorer_scaling_final.csv (producer_msg_s) --> | Score latency p50 / p95 / p99 / max (ms) <!-- source: docs/validation_results/scorer_scaling_final.csv (score_latency_*_ms) --> |
|---|---|---|---|---|
| 1,000 games at 100×, 68,054 moves | 1 | 2,816.5 | 2,813.3 | 6 / 8 / 8 / 10 |
| 60,000 games, no pacing, 3,986,438 moves | 1 | 166,698.9 | 628,541.9 | 8,908 / 16,488 / 17,346 / 17,654 |
| same | 2 | 327,186.3 | 623,209.4 | 3,035.5 / 5,468 / 5,810 / 5,987 |
| same | 4 | 564,571.3 | 569,945.3 | 14 / 114 / 134 / 148 |

At 100× speed the replay averages 2,816.5 moves per second, about 1.2 times Lichess's real average load (below) <!-- source: computed, 2,816.5 / 2,343.1 -->. One scorer handles it with a 99th-percentile score latency of 8 ms. Without pacing, throughput roughly doubles with each doubling of scorers. One and two scorers fall behind the producer, so their latencies of several seconds measure the queue. Four scorers reach 99% of the producer's rate <!-- source: computed, 564,571.3 / 569,945.3 (scorer_scaling_final.csv) --> and bring the 99th percentile down to 134 ms <!-- source: docs/validation_results/scorer_scaling_final.csv (38020-nopacing-c4: score_latency_p99_ms) -->; at that point the producer, not the scorers, limits the test.

For context, October 2026 had 6,275,657,696 moves <!-- source: docs/validation_results/data_at_scale_by_month.csv (2026-10, all, moves) -->. Spread over its 31 × 86,400 seconds, that is an average of 2,343.1 moves per second <!-- source: computed, 6,275,657,696 / 2,678,400 -->. Figure X sets the scorer rates against this line.

![Scorer throughput against the number of scorers](../figures/13_scorer_scaling.png)

*Figure X. Throughput of the scorer group without pacing, for 1, 2 and 4 scorers in one consumer group (60,000 games of October 2026, one node, 16 CPUs), and the producer's send rate, which caps it. The red line is Lichess's average load in October 2026, 2,343 moves per second. Logarithmic scale. Source: docs/validation_results/scorer_scaling_final.csv (job 38020) and docs/validation_results/data_at_scale_by_month.csv; script scripts/fig_scorer_scaling.py.*

A single scorer process handles 71 times Lichess's average load, and four handle 241 times <!-- source: computed, 166,698.9 / 2,343.1 and 564,571.3 / 2,343.1 -->. Peak hours are busier than the average: on 22 October the busiest hour started 186,455 games, 1.46 times the hourly average <!-- source: ~/exports/serving_v1_STATUS.txt (replay window lines, games per hour); computed, 186,455 / (3,055,849 / 24) -->. The margin is still two orders of magnitude, on one node.

## 13.5 Exactly-once scoring

Fast scoring is useless if games are lost or scored twice. The first full-day replay, job 32798, did both: it scored only 2,291,569 of the day's 3,055,849 games, 74.99% <!-- source: ~/exports/serving_v1/manifest.json (partial_sample: scored_games, day_games, pct_scored) -->. The log shows three causes, one after the other <!-- source: logs/serving-v1-32798.out; ~/exports/scorer_shutdown_fix_PR.md (The bug) -->:

1. **Scorers stopped on their own idle timers.** Each scorer stopped after 20 minutes without messages <!-- source: logs/serving-v1-32798.out (consumer command: --idle-timeout 1200) -->. Three stopped first, each after about 50.3 million moves <!-- source: logs/serving-v1-32798.out (scorer summaries: messages 50,260,358, 50,364,732, 50,317,056) -->.
2. **No offset commits.** Kafka then gave all 8 partitions to the last scorer <!-- source: logs/serving-v1-32798.out ("assigned partitions [0, 1, 2, 3, 4, 5, 6, 7]") -->. Because no scorer had ever committed its position, it restarted every partition at offset 0 and read the whole day again: 251,701,648 moves in total, against 201,321,897 in the topic <!-- source: logs/serving-v1-32798.out (last progress line, moves); ~/exports/serving_v1/manifest.json (day_moves) -->.
3. **The broker was stopped too early.** After a fixed one-hour wait, the job script stopped the consumer and then the broker <!-- source: logs/serving-v1-32798.out ("consumer still running after 3600s: stopping it", "stopping broker") -->. The script watched only the parent process, so the last scorer was still running and never wrote its scores. Its quarter of the games was lost.

The fix changes all three <!-- source: src/streaming/scorer.py (docstring, Offsets and rebalances); src/streaming/scorer_group.py (docstring); cluster/kafka_job.sh (shutdown order); docs/data_dictionary.md §9 (Consumer offsets) -->:

- **Offset commits per batch,** so whoever takes a partition next continues from there and reads nothing twice.
- **State handoff.** Moving a partition must also move the running statistics of its open games. The old owner writes a snapshot of each to K3 `lichess.scorer_state` and records their position in its commit; the new owner restores them and continues from the next move. Cooperative assignment means a leaving scorer moves only its own partitions.
- **Coordinated stop.** The group stops all scorers together once the producer has finished and the lag (end offset minus committed offset, over all partitions) is 0. The job script waits for every scorer before it stops the broker.
- **Time-limit handling.** Five minutes before the time limit, the script stops the producer, then the scorers, which close open games and write their output, then the broker, and reports the run as incomplete.

We tested the fix in three ways. First, `tests/test_scorer_handoff.py` hands a partition over at different offsets and in a chain of three scorers, without a broker, and checks that the final scores equal those of a single scorer <!-- source: tests/test_scorer_handoff.py (test_one_handoff_scores_every_game_once, test_two_handoffs) -->. Second, a forced-rebalance test ran each replay twice: once as a reference, and once with one scorer leaving the group while the producer was still sending. Table X compares the two runs.

*Table X. Forced-rebalance test: one scorer leaves mid-stream (job 38021)*

| Case <!-- source: docs/validation_results/scorer_rebalance.csv (case, consumers) --> | Scorer 0 leaves after (moves) <!-- source: docs/validation_results/scorer_rebalance.csv (leave_one_after) --> | Games scored / sent <!-- source: docs/validation_results/scorer_rebalance.csv (games_scored_test, games_sent) --> | Open games handed over / restored <!-- source: docs/validation_results/scorer_rebalance.csv (handed_over_open_games, games_restored) --> | Moves read twice <!-- source: docs/validation_results/scorer_rebalance.csv (reread_messages) --> | Final rows identical to reference <!-- source: docs/validation_results/scorer_rebalance.csv (rows_test, rows_different, identical) --> |
|---|---|---|---|---|---|
| 1,000 games at 100×, 2 scorers | 15,000 | 1,000 / 1,000 | 445 / 445 | 0 | 1,996 of 1,996 |
| 60,000 games, no pacing, 4 scorers | 400,000 | 60,000 / 60,000 | 1 / 1 | 0 | 119,886 of 119,886 |

The paced case is the demanding one: 445 games were in progress at the handoff, and all ended with exactly the same scores. Without pacing, games are sent one at a time, so only one was open <!-- source: docs/validation_results/scorer_rebalance.csv (handed_over_open_games, rows_different) -->.

Third, the time-limit test (job 38017) gave a replay too long for its 6-minute limit <!-- source: sacct -j 38017 (Timelimit 00:06:00) -->. Both scorers processed all 56,764 moves sent before the stop, with a lag of 0, and wrote their scores: 619 games had ended normally and 381 were closed as cut short <!-- source: logs/scorer-38017-timelimit-0_20261125T145233Z.log, logs/scorer-38017-timelimit-1_20261125T145232Z.log (summary: messages, final_games last_move and shutdown) -->. The job exited with status 124 and Slurm recorded it as failed, which is intended: an incomplete run must not look complete <!-- source: sacct -j 38017 (State FAILED); cluster/kafka_job.sh (TIME_LIMIT_EXIT 124) -->.

## 13.6 One full day of Lichess

With the fix in place, we replayed all of 22 October 2026 (job 38028). The day was fed as 24 consecutive one-hour windows into one broker, without pacing, to four scorers that emitted a score after every move, so that the dashboard can draw a full timeline <!-- source: ~/exports/serving_v2/manifest.json (replay) -->. Table X gives the result.

*Table X. Full-day replay of 22 October 2026 (job 38028)*

| Measure | Value |
|---|---|
| Games replayed and scored | 3,055,849 of 3,055,849 <!-- source: ~/exports/serving_v2/manifest.json (checks: games_scored, games_planned) --> |
| Moves in the topic | 201,321,897 <!-- source: ~/exports/serving_v2/manifest.json (checks: messages_in_topic) --> |
| Scores emitted | 204,373,478 <!-- source: ~/exports/serving_v2/manifest.json (checks: scores_emitted, scores_in_topic) --> |
| Duplicate rows / moves read twice / lag at stop | 0 / 0 / 0 <!-- source: ~/exports/serving_v2/manifest.json (checks) --> |
| Hourly windows fully scored | 24 of 24 <!-- source: ~/exports/serving_v2/manifest.json (checks: windows_fully_scored) --> |
| Elapsed time | 2 h 03 min (02:02:48), on fortran with 16 CPUs <!-- source: sacct -j 38028 (Elapsed, AllocCPUS, NodeList) --> |
| Cost | 32.7 core-hours, CPU efficiency 0.76 <!-- source: docs/validation_results/cluster_usage.csv (serving_v2 replay: core_hours, cpu_efficiency) --> |

A day of Lichess took about two hours, 11.7 times faster than real time <!-- source: computed, 86,400 s / 7,368 s (sacct -j 38028, Elapsed 02:02:48) -->, including the start-up of the producer for each of the 24 windows <!-- source: ~/exports/serving_v2/manifest.json (replay: 24 consecutive 1-hour windows) -->. Chapter 16 shows what these scores look like on the dashboard. The product prototype of section 7.4 runs the same rule offline on PGN files uploaded by an organiser.

## 13.7 Limitations

- **Replay, not live.** The stream is fed with past games from the lake. A producer reading Lichess's live game streams, with real network delays, is further work.
- **One broker, no replication.** If the broker fails, the run fails. That is fine for tests that can be rerun; a production service would need a permanent, replicated Kafka cluster.
- **Latency measured on one node.** Producer, broker and scorers shared one node and one clock, so our millisecond figures are a lower bound for a real network.
- **A timing-only rule.** `timing-z-v1` uses no engine analysis. It ranks games for review and cannot show that a player used an engine.
- **The 128-core issue does not apply here.** The parser's write stall at 128 cores (chapter 9) cannot affect these tests, which used 8 or 16 CPUs <!-- source: sacct -j 28524,28525,28533,29064,32798,38017,38020,38021,38028 (AllocCPUS) --> and no Spark writes.

The scorer keeps up with Lichess's load with a wide margin and scores every game exactly once, including across rebalances and time limits. Chapter 15 turns from how the scores are produced to the legal and ethical questions they raise.
