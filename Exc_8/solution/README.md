# Exercise 8 – Solution: The crash report, live

Gali Mustapha Oluwatoyin (galimo201516-web)

I ran the exercise on Windows with Ubuntu 24.04 (WSL2) and Docker, using the notebook in Jupyter (`spark-lab`). My notebook is `exercise8.ipynb` in this folder; the Spark UI screenshots are `ui-runs.png`, `ui-delay.png` and `ui-state.png`, the other screenshots are in `screenshots`.

## The example (watermark 5 s, output mode append)

![example check](screenshots/01_example_check.png)

The exercise expects the example to serve the on-call engineer and fail the operations team, because a 5 s watermark closes an interval before the late records (up to 30 s late) arrive. In my run it was the other way round: the operations team was served (99.2 % correct; only 3 problems missing and 2 with a wrong count, all because one crash arrived 23 to 28 s late), but the on-call engineer was **not** (p95 87.2 s). My laptop was very slow during this run (the log says "the query wrote no alerts in 60 s"), so the query fell far behind real time. A query that is far behind acts as if it waits a long time: most late records were already in Kafka when their interval was processed, so the report was almost correct, but every alert came much too late. The run did not even reach the planned restart. Normally the append query writes an interval only after the watermark passes its end, so all rows of an interval come together, as in `show_alerts` (all 10 rows written at 13:26:24 for the interval 13:26:00 to 13:26:10).

![example alerts](screenshots/02_example_alerts.png)

So the example cannot serve both teams with one setting: a short wait loses late records, and a long wait (or a slow query) makes the alerts late.

## 1. My decision: architecture B, alert early and correct later

```python
def start_query():
    records = read_stream().withWatermark("event_time", "30 seconds")   # keep each interval open 30 s for late records
    return write_alerts(crash_report(records), mode="update")           # alert as soon as it exists, new version when the count changes
```

I chose B because one query serves both teams. With output mode `update`, a row is written as soon as a user has 3 crashes in an interval, so the on-call engineer gets the alert quickly. The 30 s watermark keeps every interval open long enough for the late records, and each time the count changes a new version of the row is written with the same key (interval + user). The operations team keeps the latest version per key and so gets the correct count.

A (wait 30 s, append) would give a correct report, but every alert would come at least 30 s after the interval ends, which breaks the 20 s limit. C (Lambda) would also work, but it needs two systems, the stream and the batch job of Exercise 7, and the alerts and the report can disagree.

**What B costs:**
- Nobody waits, but **every reader of `crash_alerts` must handle several messages for the same key**. The pager must page only on the first one, and `ops_view` must keep the last one. A reader that simply counts messages counts problems twice.
- An early alert can show a lower count than the final one (it is sent at 3, the truth may be 4).
- The topic carries more messages (884 messages for 704 problems in my run), and Spark keeps the state of every interval 30 s longer.

## 2. My query in Spark

![check B](screenshots/03_check_B.png)

**Result:** on-call engineer served (p50 0.9 s, p95 12.7 s, all 704 problems paged), operations team served (704 of 704 rows correct).

**How it runs.** Spark runs the query in micro-batches. Each micro-batch reads the new records of `logs`, updates the counts per (interval, user) in the **state**, writes the changed rows to `crash_alerts` and then notes in the **checkpoint** that the batch is done. The **watermark** is the highest event time seen minus 30 s; when it passes the end of an interval, Spark drops that interval's state.

![ui-delay](ui-delay.png)

**Why the delay is what it is.** In `ui-delay.png` most micro-batches take about 1.5 to 3 s (one peak of about 7 s right after the restart). In update mode an alert is written in the micro-batch where the third crash arrives, so the delay is mostly one batch duration. Many alerts even arrive before the interval ends (p50 0.9 s after the end). The slow ones (p95 12.7 s) are problems whose third crash arrived late, and the batches right after the restart. The Global Watermark Gap stays at about 30 s, as set: the watermark only decides when state is dropped, not when an alert is sent, so in B it does not delay the alerts.

![ui-state](ui-state.png)

**What it keeps and what it loses.** The state stays between about 1,800 and 2,500 rows: the counts of all (interval, user) pairs that the watermark has not passed yet, about four intervals. It rises within an interval and drops each time the watermark passes an interval end. Late rows dropped by the watermark: only 1 record in the whole run, in the first batch after the restart; all other late records arrived within the 30 s and were counted. That is why the report was 100 % correct.

![ui-runs](ui-runs.png)

**What the restart reused.** My two runs of `crash_alerts` (the FAILED one is the simulated crash) have the **same ID** (`5cafdb50-...`) but **different Run IDs**. The ID belongs to the checkpoint: the restarted run continued from the offsets of `logs` where the old one stopped and with the saved state (the open counts). Only the Run ID is new. The example's two runs have another ID because `check_all` deleted the checkpoint before my run.

**Exercise 7.** The checkpoint behaves like **architecture A (state file)**: Spark first writes the micro-batch to Kafka and only then notes in the checkpoint that it is done. The simulated crash came exactly between these two steps, so after the restart Spark ran that micro-batch again and wrote its alerts a second time. Like A in Exercise 7, this gives at-least-once output; it does not lose data, but it can repeat it.

## 3. The pager

In my run the pager turned **884 messages into 704 pages**. It ignored:
- **46 repeats**: the micro-batch that was written again after the restart, as explained above (same key, same count);
- **134 updates**: in update mode a problem is sent again every time its count changes, for example from 3 to 4 when another crash arrives, often a late one.

Both come from my architecture: update mode sends new versions on purpose, and the checkpoint repeats the last batch after a crash. Without the pager's `if key not in paged`, the on-call engineer would get a new page for every message: **884 pages for 704 problems**, so 180 extra pages, some of them for the same problem two or three times. That is alert fatigue, and the engineer could not tell a new problem from an old one.

## 4. Output of `check_all`

```
THE CHECK: 250,400 log records in 130 s, 12,575 of them late (by up to 30 s);
           your query was stopped once and restarted from its checkpoint.
THE TRUTH: 704 problems (a user with more than 2 severe crashes in one 10-second interval) in 8 intervals,
           counted over every record written, late ones included.

ON-CALL ENGINEER: a page at most 20 s after the interval ends, for 95 % of the problems
  delay of the page after the interval ends            p50 0.9 s · p95 12.7 s        MET
  problems paged                                       704 of 704 (100.0 %)
  messages in crash_alerts → pages                     884 → 704
    ignored: repeats (written again after the restart)  46
    ignored: updates (a new count, same problem)        134

OPERATIONS TEAM: a correct report, at least 99 % of the rows right, late records included
  rows correct (right problem, right count)            704 of 704 (100.0 %)          MET
    missing: a problem not in the report               0
    wrong count                                        0
    extra: in the report, but not a problem            0
  read from                                            ops_view(messages)

RESULT: on-call engineer served (p95 12.7 s, needs ≤ 20 s) · operations team served (100.0 % correct, needs ≥ 99 %)
```
