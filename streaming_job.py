"""
Hospital Patient Monitoring - Spark Structured Streaming job (Scenario B).

Reads ICU vital-sign records from a watched directory (simulated IoMT stream),
computes the average heart rate per patient over a 2-minute TUMBLING window
(with a watermark for late data), and raises a clinical alert when a patient's
average heart rate exceeds 100 bpm in TWO CONSECUTIVE windows.

Run:
    python3 streaming_job.py
(then start stream_simulator.py in a second terminal)
"""

import os
import sys

# Alerts must reach the console immediately, even when stdout is redirected.
sys.stdout.reconfigure(line_buffering=True)

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (DoubleType, StringType, StructField,
                               StructType, TimestampType)

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
INPUT_DIR = os.path.join(BASE_DIR, "data", "stream_input")
CHECKPOINT_DIR = os.path.join(BASE_DIR, "checkpoint")
ALERT_OUTPUT_DIR = os.path.join(BASE_DIR, "data", "alerts")

HR_THRESHOLD_BPM = 100.0      # clinical threshold for elevated heart rate
WINDOW_DURATION = "2 minutes"  # tumbling window size (Scenario B)
WATERMARK_DELAY = "1 minute"   # how late an event may arrive and still count

# Schema of the simulated IoMT Health Monitoring records
SCHEMA = StructType([
    StructField("patient_id", StringType()),
    StructField("event_time", TimestampType()),
    StructField("heart_rate", DoubleType()),
    StructField("spo2", DoubleType()),
    StructField("body_temp", DoubleType()),
])

# Driver-side state for the consecutive-window rule:
# patient_id -> end timestamp of that patient's most recent ELEVATED window.
# A new elevated window whose start equals this end is "consecutive".
last_elevated_window_end = {}


def process_batch(batch_df, batch_id):
    """Runs once per micro-batch on the finalized window aggregates.

    Rows arrive here only after the watermark has passed the window end
    (append output mode), so each (patient, window) appears exactly once.
    """
    rows = batch_df.orderBy("patient_id", "window_start").collect()
    if not rows:
        return

    print(f"\n=== Batch {batch_id}: {len(rows)} finalized window(s) ===")
    print(f"{'patient':<10}{'window start':<22}{'window end':<22}{'avg HR':>8}{'n':>5}")
    for r in rows:
        print(f"{r.patient_id:<10}{str(r.window_start):<22}{str(r.window_end):<22}"
              f"{r.avg_heart_rate:>8.1f}{r.num_readings:>5}")

    alerts = []
    for r in rows:
        elevated = r.avg_heart_rate > HR_THRESHOLD_BPM
        if elevated:
            prev_end = last_elevated_window_end.get(r.patient_id)
            if prev_end == r.window_start:
                alerts.append(r)
            last_elevated_window_end[r.patient_id] = r.window_end
        elif r.patient_id in last_elevated_window_end:
            # A normal window breaks the streak.
            del last_elevated_window_end[r.patient_id]

    for a in alerts:
        print(
            "\n*** CLINICAL ALERT: SUSTAINED ELEVATED HEART RATE ***\n"
            f"    patient_id : {a.patient_id}\n"
            f"    window     : {a.window_start} -> {a.window_end}\n"
            f"    avg HR     : {a.avg_heart_rate:.1f} bpm "
            f"(> {HR_THRESHOLD_BPM:.0f} bpm for 2 consecutive 2-min windows)\n"
            f"    readings   : {a.num_readings}\n"
            "*****************************************************"
        )

    if alerts:
        alert_df = batch_df.sparkSession.createDataFrame(alerts, batch_df.schema)
        (alert_df.withColumn("alert", F.lit("SUSTAINED_ELEVATED_HR"))
                 .coalesce(1)
                 .write.mode("append")
                 .option("header", True)
                 .csv(ALERT_OUTPUT_DIR))


def main():
    spark = (SparkSession.builder
             .appName("HospitalPatientMonitoring")
             .master("local[*]")
             .config("spark.sql.shuffle.partitions", "4")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    # 1. Streaming source: watched directory of CSV files (simulated IoMT feed)
    vitals = (spark.readStream
              .schema(SCHEMA)
              .option("maxFilesPerTrigger", 1)
              .csv(INPUT_DIR))

    # 2. Watermark + tumbling 2-minute window: average HR per patient per window
    windowed = (vitals
                .withWatermark("event_time", WATERMARK_DELAY)
                .groupBy(F.window("event_time", WINDOW_DURATION),
                         F.col("patient_id"))
                .agg(F.avg("heart_rate").alias("avg_heart_rate"),
                     F.count("*").alias("num_readings"))
                .select(F.col("window.start").alias("window_start"),
                        F.col("window.end").alias("window_end"),
                        "patient_id", "avg_heart_rate", "num_readings"))

    # 3. Alert condition (two consecutive elevated windows) is evaluated in
    #    foreachBatch on the finalized windows emitted in append mode.
    query = (windowed.writeStream
             .outputMode("append")
             .foreachBatch(process_batch)
             .option("checkpointLocation", CHECKPOINT_DIR)
             .trigger(processingTime="5 seconds")
             .start())

    print(f"Streaming job started. Watching: {INPUT_DIR}")
    print("Start stream_simulator.py in another terminal to feed data.\n")
    try:
        query.awaitTermination()
    except KeyboardInterrupt:
        query.stop()
        sys.exit(0)


if __name__ == "__main__":
    main()
