"""Exercises 10-12: batch climate records and seasonal profile enrichment."""
import argparse
import json
import os
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.window import Window
from common import json_bytes, country_city_path

p = argparse.ArgumentParser()
p.add_argument("--hdfs-root", default="/hdfs-data")
p.add_argument("--bootstrap", default="kafka:9092")
p.add_argument("--mode", choices=["all", "records", "profile"], default="all")
a = p.parse_args()
FRONTEND_OUTPUT = os.getenv("FRONTEND_OUTPUT", "/home/jovyan/frontend")
spark = SparkSession.builder.appName("weather-history-analysis").getOrCreate()
spark.sparkContext._jsc.hadoopConfiguration().set("fs.defaultFS", "hdfs://namenode:9000")
base = spark.read.json(f"{a.hdfs_root}/*/*/weather_history_raw/*.jsonl")
base = base.withColumn("date", F.to_date("date"))
# Older archive exports may not include daily mean fields; add them as null so
# the analysis can use the daily maxima fallback until a refreshed archive lands.
for optional in ("temperature_2m_mean", "wind_speed_10m_mean"):
    if optional not in base.columns:
        base = base.withColumn(optional, F.lit(None).cast("double"))
# A corrected re-fetch may coexist with the original archive. Keep one row per
# city/date and prefer non-null corrected mean temperatures.
base = base.groupBy("country", "city", "date").agg(
    *[F.first(c, ignorenulls=True).alias(c) for c in ["latitude", "longitude", "source",
      "temperature_2m_mean", "temperature_2m_max", "temperature_2m_min", "precipitation_sum",
      "wind_speed_10m_mean", "wind_speed_10m_max", "wind_gusts_10m_max", "weather_code"]])
base = base.withColumn("temperature_daily_mean", F.coalesce(
    F.col("temperature_2m_mean"),
    (F.col("temperature_2m_max") + F.col("temperature_2m_min")) / 2.0))
base = base.withColumn("wind_daily_mean", F.coalesce(F.col("wind_speed_10m_mean"), F.col("wind_speed_10m_max")))
base = base.withColumn("month", F.month("date"))
if a.mode in ("all", "records"):
    rain_window = Window.partitionBy("country", "city").orderBy("date").rowsBetween(-6, 0)
    rainy = base.withColumn("precipitation_7d", F.sum("precipitation_sum").over(rain_window))
    records = rainy.groupBy("country", "city").agg(
        F.max_by(F.struct("date", "temperature_2m_max"), "temperature_2m_max").alias("hottest_day"),
        F.min_by(F.struct("date", "temperature_2m_min"), "temperature_2m_min").alias("coldest_day"),
        F.max_by(F.struct("date", "wind_gusts_10m_max"), "wind_gusts_10m_max").alias("strongest_gust"),
        F.max_by(F.struct(F.date_sub("date", 6).alias("start_date"), F.col("date").alias("end_date"),
                          F.col("precipitation_7d").alias("precipitation_sum_7d")),
                 "precipitation_7d").alias("wettest_7_day_period"))
    records_json = spark.createDataFrame(records.toJSON().map(lambda row: (row,)), ["value"])
    (records_json.selectExpr("CAST(value AS STRING)").write.format("kafka")
        .option("kafka.bootstrap.servers", a.bootstrap).option("topic", "weather_records").save())
    for location in records.select("country", "city").distinct().collect():
        country, city = location["country"], location["city"]
        (records.filter((F.col("country") == country) & (F.col("city") == city))
            .write.mode("overwrite").json(f"{country_city_path(a.hdfs_root, country, city)}/weather_records"))
    print("Per-city climate records sent to weather_records, including the wettest seven-day period")
    frontend = FRONTEND_OUTPUT
    if os.path.isdir(frontend):
        with open(os.path.join(frontend, "climate_records.json"), "w", encoding="utf-8") as out:
            json.dump([json.loads(row) for row in records.toJSON().collect()], out, ensure_ascii=False)
if a.mode in ("all", "profile"):
    stats = base.groupBy("country", "city", "month").agg(
        F.avg("temperature_daily_mean").alias("temp_mean"), F.avg("wind_daily_mean").alias("wind_mean"),
        F.stddev_pop("temperature_daily_mean").alias("temp_std"), F.stddev_pop("wind_daily_mean").alias("wind_std"),
        F.min("temperature_2m_min").alias("temp_min"), F.max("temperature_2m_max").alias("temp_max"),
        F.min("wind_daily_mean").alias("wind_min"), F.max("wind_daily_mean").alias("wind_max"),
        F.expr("percentile_approx(temperature_daily_mean, 0.5)").alias("temp_median"),
        F.expr("percentile_approx(temperature_daily_mean, 0.25)").alias("temp_q25"),
        F.expr("percentile_approx(temperature_daily_mean, 0.75)").alias("temp_q75"),
        F.expr("percentile_approx(wind_daily_mean, 0.5)").alias("wind_median"),
        F.expr("percentile_approx(wind_daily_mean, 0.25)").alias("wind_q25"),
        F.expr("percentile_approx(wind_daily_mean, 0.75)").alias("wind_q75"),
        F.avg(((F.col("temperature_2m_max") >= 25) | (F.col("wind_speed_10m_max") >= 10)).cast("double")).alias("alert_probabilities"),
        F.count("*").alias("observations"))
    locations = base.select("country", "city").distinct()
    months = spark.range(1, 13).select(F.col("id").cast("int").alias("month"))
    calendar = locations.crossJoin(months)
    enriched = calendar.join(stats, ["country", "city", "month"], "left")
    w = Window.partitionBy("country", "city")
    enriched = (enriched.withColumn("month_missing", F.col("observations").isNull())
        .withColumn("months_present", F.sum(F.when(F.col("observations").isNotNull(), 1).otherwise(0)).over(w))
        .withColumn("is_valid", (F.col("months_present") == 12)
                    & F.coalesce(F.col("temp_mean").between(-50, 60), F.lit(False))
                    & F.coalesce(F.col("wind_mean").between(0, 60), F.lit(False))))
    output = enriched.withColumn("profile_year", F.year(F.current_date()))
    profile_year = output.select("profile_year").first()[0]
    if os.path.isdir(FRONTEND_OUTPUT):
        with open(os.path.join(FRONTEND_OUTPUT, "seasonal_profile.json"), "w", encoding="utf-8") as out:
            json.dump([json.loads(row) for row in output.toJSON().collect()], out, ensure_ascii=False)
    for location in output.select("country", "city").distinct().collect():
        country, city = location["country"], location["city"]
        city_rows = output.filter((F.col("country") == country) & (F.col("city") == city)).drop("profile_year")
        city_root = country_city_path(a.hdfs_root, country, city)
        city_rows.write.mode("overwrite").json(f"{city_root}/seasonal_profile")
        city_rows.write.mode("overwrite").json(f"{city_root}/seasonal_profile_enriched/{profile_year}/profile.json")
    print("12-month profiles with missing-month flags and plausibility validation saved per city")
if os.path.isdir(FRONTEND_OUTPUT) and a.mode in ("all", "profile"):
    historic = base.select("date", "country", "city", "temperature_daily_mean", "temperature_2m_max", "temperature_2m_min",
                           "wind_speed_10m_mean", "wind_speed_10m_max", "precipitation_sum", "weather_code")
    with open(os.path.join(FRONTEND_OUTPUT, "history_data.json"), "w", encoding="utf-8") as out:
        json.dump([json.loads(row) for row in historic.toJSON().collect()], out, ensure_ascii=False)
spark.stop()
