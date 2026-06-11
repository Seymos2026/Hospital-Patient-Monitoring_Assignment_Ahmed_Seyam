# Hospital Patient Monitoring — Spark Structured Streaming (Scenario B)

**Course:** ENGR 5785G — Real-time Data Analytics for IoT 
**Scenario:** B — Hospital Patient Monitoring (IoMT Health Monitoring, Kaggle)
**Dataset:** [`prokashbarmancu/iomt-alert`](https://www.kaggle.com/datasets/prokashbarmancu/iomt-alert) (auto-downloaded with kagglehub)
**Window type:** Tumbling, 2 minutes
**Alert:** Average heart rate > 100 bpm in **two consecutive** windows → clinical alert with patient ID

## What this pipeline does

ICU vital-sign readings from the Kaggle IoMT dataset are replayed as a live
stream: CSV files dropped into a watched directory. The Spark job:

1. Ingests them with `readStream` (file/directory source, `maxFilesPerTrigger = 1`
   so files are consumed incrementally like a live feed).
2. Applies `withWatermark("event_time", "1 minute")` and groups by a
   **2-minute tumbling window** + `patient_id`, computing `avg(heart_rate)`.
3. Emits finalized windows (append mode) into `foreachBatch`, where the alert
   condition is evaluated: a patient whose average HR exceeds **100 bpm in two
   back-to-back windows** raises a **CLINICAL ALERT** printed to the console and
   appended to `data/alerts/` as a filtered output stream.

A single short spike (e.g. one 150 bpm reading) does **not** alert — it gets
averaged away inside its window and never produces two consecutive elevated
windows. That is exactly the clinical requirement: detect *sustained*
tachycardia, not measurement noise.

## The dataset, and how it is streamed

The Kaggle file (`patients_data_with_alerts.xlsx`, 50,000 rows) is a
**snapshot**: each row is one reading from a distinct `Patient Number`
(1–50,000) with vitals (`Heart Rate (bpm)`, `SpO2 Level (%)`, body
temperature, …) but **no timestamp column**. Since the assignment asks to
*simulate* streaming, the replay script imposes the time-series structure at
replay time:

- `patient_id` = `"P" + (Patient Number mod 50)` — the 50,000 readings become
  a ward of **50 ICU patients**, each with a long sequence of readings.
- `event_time` = stream start + `(row_index ÷ 50) × 10 s` — in row order,
  every patient produces one reading every 10 seconds.

So a 2-minute tumbling window holds 12 readings per patient, and a 24,000-row
sample (within the assignment's 10k–50k guidance) yields 80 minutes of event
time, i.e. 40 tumbling windows for each of the 50 patients. No vital-sign values are modified — only IDs are
folded and timestamps assigned.

## Repository layout

```
hospital_patient_monitoring/
├── streaming_job.py           # the Spark Structured Streaming job
├── stream_simulator.py        # replays the Kaggle dataset into the watched dir
├── README.md                  # this file (run guide + design explanation)
├── sample_console_output.txt  # captured output from a verified run
├── data/
│   ├── stream_input/          # watched directory (streaming source)
│   └── alerts/                # alert records written by the job
└── checkpoint/                # Spark streaming checkpoint (state + progress)
```

## Requirements

- Python 3.9+
- Java 17 or 21 on `PATH`
- `pip install pyspark kagglehub pandas openpyxl`

(The dataset is public, so kagglehub downloads it without Kaggle credentials.)

## How to run

Open **two terminals** in this folder.

**Terminal 1 — start the streaming job (start this first):**

```bash
python3 streaming_job.py
```

**Terminal 2 — replay the Kaggle dataset as a stream:**

```bash
python3 stream_simulator.py            # downloads the dataset on first run
```

Useful options: `--rows 12000` (smaller sample), `--delay 1.5` (seconds
between emitted files), `--synthetic` (deterministic synthetic feed where
patient P003 has sustained tachycardia and P007 a single spike — handy for
demonstrating that one spike does **not** alert).

As windows finalize you will see per-window tables and alerts like:

```
*** CLINICAL ALERT: SUSTAINED ELEVATED HEART RATE ***
    patient_id : P017
    window     : 2026-06-11 12:34:00 -> 2026-06-11 12:36:00
    avg HR     : 112.8 bpm (> 100 bpm for 2 consecutive 2-min windows)
    readings   : 12
*****************************************************
```

Take the screenshot of this console output for the submission.

To re-run from scratch, clear the working directories first:

```bash
rm -rf checkpoint data/stream_input/* data/alerts
```

## Written explanation

### Why a tumbling window?

The clinical question is "is this patient's heart rate *sustained* above
100 bpm?", which needs the timeline cut into **fixed, non-overlapping,
contiguous** 2-minute intervals:

- **Non-overlapping:** each vital-sign reading is counted in exactly one
  window, so one transient spike can never contaminate several windows and
  masquerade as a sustained episode. A *sliding* window would do exactly that —
  a single 160 bpm reading would inflate every overlapping window it falls
  into, multiplying false alarms in a setting where alarm fatigue is a real
  patient-safety problem.
- **Contiguous:** tumbling windows tile time with no gaps, which makes
  "two consecutive windows" well-defined — window *n+1* starts exactly where
  window *n* ends. The 2-window rule is what turns a threshold check into a
  *sustained-condition* detector (≥ ~2–4 minutes of elevation).
- **Session windows don't fit** either: vitals arrive continuously at a fixed
  cadence, so there are no activity gaps to delimit sessions.

Tumbling is also the cheapest option: each event updates exactly one window's
state instead of several, which matters when monitoring many patients.

### Where the pipeline requires state

1. **Windowed aggregation state (managed by Spark).** The running
   `avg(heart_rate)` and count for every open `(patient_id, 2-min window)`
   pair live in Spark's state store between micro-batches, because a window's
   readings arrive spread across many micro-batches. `withWatermark` bounds
   this state: once the event-time watermark (max event time − 1 minute)
   passes a window's end, the window is finalized, emitted once in append
   mode, and its state is evicted. Without the watermark this state would
   grow forever.
2. **Cross-window alert state (custom, in `foreachBatch`).** "Elevated in two
   *consecutive* windows" cannot be decided from one window alone, so the job
   keeps a small dictionary mapping each patient to the end-timestamp of their
   most recent *elevated* window. When a newly finalized elevated window's
   start equals that stored end, the streak is consecutive and the alert
   fires; a normal window clears the entry. (At this local/assignment scale a
   driver-side dict is sufficient; the production-grade equivalent is
   `applyInPandasWithState` / `flatMapGroupsWithState` so the state is
   checkpointed and fault-tolerant.)
3. **Source/sink progress state.** The checkpoint directory records which
   input files have been processed and the watermark value, so the query can
   restart without re-counting or skipping data.

## Mapping to the assignment requirements

| Requirement | Where |
|---|---|
| Public dataset (10k–50k rows) | Kaggle `prokashbarmancu/iomt-alert`, 24,000-row replay |
| `readStream` with watched directory | `streaming_job.py` — `spark.readStream...csv(INPUT_DIR)` |
| Window aggregation with `withWatermark` | `streaming_job.py` — 2-min tumbling window, 1-min watermark |
| Alert condition as filtered output stream | `streaming_job.py` — `process_batch` filters elevated consecutive windows, prints alerts, writes `data/alerts/` |
| Screenshot of alert firing | run the two commands above, capture Terminal 1 |
