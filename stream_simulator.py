"""
IoMT stream simulator for the Hospital Patient Monitoring assignment.

Default mode replays the Kaggle dataset (prokashbarmancu/iomt-alert,
"IoMT Health Monitoring") as a live ICU feed: it downloads the dataset with
kagglehub, then drops one CSV file per minute of event time into the watched
directory that streaming_job.py reads with readStream.

The Kaggle file is a 50,000-row snapshot with no timestamp column and a
unique Patient Number per row, so streaming structure is imposed at replay
time (the assignment asks to *simulate* streaming):
  - patient_id  = "P" + (Patient Number mod 50)  -> a ward of 50 ICU patients
  - event_time  = base + (row_index // 50) * 10s -> one reading per patient
                                                    every 10 s, in row order

Usage:
    python3 stream_simulator.py                  # replay Kaggle dataset
    python3 stream_simulator.py --rows 12000     # smaller sample
    python3 stream_simulator.py --synthetic      # synthetic fallback feed
"""

import argparse
import csv
import os
import random
import time
from datetime import datetime, timedelta

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
INPUT_DIR = os.path.join(BASE_DIR, "data", "stream_input")

HEADER = ["patient_id", "event_time", "heart_rate", "spo2", "body_temp"]

KAGGLE_DATASET = "prokashbarmancu/iomt-alert"
KAGGLE_FILE = "patients_data_with_alerts.xlsx"
NUM_WARD_PATIENTS = 50           # Kaggle rows are folded onto this many patients
READING_INTERVAL_S = 10          # one vital-sign reading every 10 s
TOTAL_EVENT_MINUTES = 20         # event-time span of the synthetic feed


def aligned_base_time():
    """Now, floored to an even minute so 2-min tumbling windows line up."""
    base = datetime.now().replace(second=0, microsecond=0)
    return base - timedelta(minutes=base.minute % 2)


def kaggle_minutes(rows_limit):
    """Replay the Kaggle IoMT dataset as per-minute buckets of readings."""
    import kagglehub
    import pandas as pd

    path = kagglehub.dataset_download(KAGGLE_DATASET)
    df = pd.read_excel(os.path.join(path, KAGGLE_FILE)).head(rows_limit)
    print(f"loaded {len(df)} rows from Kaggle dataset {KAGGLE_DATASET}")

    base = aligned_base_time()
    readings_per_minute = NUM_WARD_PATIENTS * (60 // READING_INTERVAL_S)
    minutes = []
    for start in range(0, len(df), readings_per_minute):
        chunk = df.iloc[start:start + readings_per_minute]
        rows = []
        for offset, (_, r) in enumerate(chunk.iterrows()):
            idx = start + offset
            ts = base + timedelta(seconds=(idx // NUM_WARD_PATIENTS)
                                  * READING_INTERVAL_S)
            rows.append([
                f"P{int(r['Patient Number']) % NUM_WARD_PATIENTS:03d}",
                ts.strftime("%Y-%m-%d %H:%M:%S"),
                float(r["Heart Rate (bpm)"]),
                float(r["SpO2 Level (%)"]),
                round(float(r["Body Temperature (°C)"]), 1),
            ])
        minutes.append(rows)
    return minutes


def synthetic_heart_rate(patient_id, minute, rng):
    """Baseline ~60-95 bpm; P003 sustained tachycardia; P007 single spike."""
    if patient_id == "P003" and 4 <= minute < 12:
        return rng.uniform(110, 130)          # sustained -> consecutive windows
    if patient_id == "P007" and minute == 6:
        return rng.uniform(140, 160)          # one-off spike, recovers at once
    return rng.uniform(62, 95)


def synthetic_minutes():
    """Synthetic fallback feed: 8 patients, 20 minutes of event time."""
    rng = random.Random(42)
    base = aligned_base_time()
    patients = [f"P{i:03d}" for i in range(1, 9)]
    minutes = []
    for minute in range(TOTAL_EVENT_MINUTES):
        rows = []
        for sec in range(0, 60, READING_INTERVAL_S):
            ts = base + timedelta(minutes=minute, seconds=sec)
            for pid in patients:
                rows.append([
                    pid,
                    ts.strftime("%Y-%m-%d %H:%M:%S"),
                    round(synthetic_heart_rate(pid, minute, rng), 1),
                    round(rng.uniform(94, 100), 1),
                    round(rng.uniform(36.2, 37.4), 1),
                ])
        minutes.append(rows)
    return minutes


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--delay", type=float, default=1.5,
                    help="wall-clock seconds between emitted files")
    ap.add_argument("--rows", type=int, default=24000,
                    help="number of Kaggle rows to replay (10k-50k)")
    ap.add_argument("--synthetic", action="store_true",
                    help="use the synthetic feed instead of the Kaggle dataset")
    args = ap.parse_args()

    os.makedirs(INPUT_DIR, exist_ok=True)
    minutes = synthetic_minutes() if args.synthetic else kaggle_minutes(args.rows)

    for i, rows in enumerate(minutes):
        path = os.path.join(INPUT_DIR, f"vitals_{i:04d}.csv")
        tmp = path + ".tmp"
        with open(tmp, "w", newline="") as f:
            w = csv.writer(f)
            w.writerow(HEADER)
            w.writerows(rows)
        os.rename(tmp, path)  # atomic move so Spark never sees partial files
        print(f"emitted {os.path.basename(path)} "
              f"({len(rows)} readings, event minute {i})")
        time.sleep(args.delay)

    print("Simulation complete.")


if __name__ == "__main__":
    main()
