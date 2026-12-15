"""Exercise 8: create four PNG visualizations from HDFS JSONL alert logs."""
import argparse
import json
import pandas as pd
from pyspark.sql import SparkSession, functions as F

p = argparse.ArgumentParser()
p.add_argument("--hdfs-root", default="/hdfs-data")
p.add_argument("--city", default="")
p.add_argument("--country", default="")
p.add_argument("--output", default="/home/jovyan/frontend")
p.add_argument("--frontend-output", default="/home/jovyan/frontend")
a = p.parse_args()
spark = SparkSession.builder.appName("weather-dashboard-batch").getOrCreate()
df = spark.read.json(f"{a.hdfs_root}/*/*/alerts.json")
if a.city: df = df.filter(F.col("city") == a.city)
if a.country: df = df.filter(F.col("country") == a.country)
df = df.withColumn("event_time", F.to_timestamp("event_time"))
pdf = df.select("event_time", "temperature", "windspeed", "weather_code", "country", "city", "wind_alert_level", "heat_alert_level").dropna(subset=["event_time"]).toPandas()
if pdf.empty: raise SystemExit("No HDFS alert rows matched; run hdfs_alerts.py first.")
pdf["event_time"] = pdf["event_time"].astype(str)
records = pdf.to_dict(orient="records")
for record in records:
    for key, value in record.items():
        if pd.isna(value):
            record[key] = None
import matplotlib.pyplot as plt
import os
os.makedirs(a.output, exist_ok=True)
with open(os.path.join(a.output, "dashboard_data.json"), "w", encoding="utf-8") as out:
    json.dump(records, out, ensure_ascii=False, allow_nan=False)
if os.path.isdir(a.frontend_output):
    with open(os.path.join(a.frontend_output, "dashboard_data.json"), "w", encoding="utf-8") as out:
        json.dump(records, out, ensure_ascii=False, allow_nan=False)
for col, title, filename, ylabel in [("temperature", "Temperature over time", "temperature.png", "°C"), ("windspeed", "Wind speed over time", "wind.png", "m/s")]:
    if col in pdf:
        fig, ax = plt.subplots(figsize=(11, 4)); ax.plot(pdf.event_time, pdf[col], marker="."); ax.set(title=title, ylabel=ylabel); fig.tight_layout(); fig.savefig(os.path.join(a.output, filename)); plt.close(fig)
counts = pdf.melt(id_vars=["event_time"], value_vars=["wind_alert_level", "heat_alert_level"], var_name="alert_type", value_name="level").groupby(["alert_type", "level"]).size().unstack(fill_value=0)
fig, ax = plt.subplots(figsize=(8, 4)); counts.plot(kind="bar", ax=ax); ax.set(title="Alert counts by type and level", ylabel="Messages"); fig.tight_layout(); fig.savefig(os.path.join(a.output, "alerts.png")); plt.close(fig)
if "weather_code" in pdf:
    most_common = pdf.groupby("country").weather_code.agg(lambda s: s.mode().iloc[0] if not s.mode().empty else None)
    fig, ax = plt.subplots(figsize=(8, 4)); most_common.plot(kind="bar", ax=ax); ax.set(title="Most frequent weather code by country", ylabel="WMO code"); fig.tight_layout(); fig.savefig(os.path.join(a.output, "weather_codes.png")); plt.close(fig)
print(f"Charts written to {a.output}")
spark.stop()
