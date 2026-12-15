"""Exercise 13: join live weather with enriched monthly reference profiles."""
import os
import json
from pyspark.sql import SparkSession, functions as F, types as T
from common import safe_path

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
HDFS_ROOT = os.getenv("HDFS_ROOT", "/hdfs-data")
FRONTEND_OUTPUT = os.getenv("FRONTEND_OUTPUT", "/home/jovyan/frontend")
spark = SparkSession.builder.appName("weather-anomalies").getOrCreate()
spark.sparkContext._jsc.hadoopConfiguration().set("fs.defaultFS", "hdfs://namenode:9000")
profile = spark.read.json(f"{HDFS_ROOT}/*/*/seasonal_profile_enriched/*/profile.json")
schema = T.StructType([T.StructField("city", T.StringType()), T.StructField("country", T.StringType()),
    T.StructField("event_time", T.StringType()), T.StructField("temperature", T.DoubleType()),
    T.StructField("windspeed", T.DoubleType()), T.StructField("wind_alert_level", T.StringType()),
    T.StructField("heat_alert_level", T.StringType())])
source = spark.readStream.format("kafka").option("kafka.bootstrap.servers", BOOTSTRAP).option("subscribe", "weather_transformed").option("startingOffsets", "latest").load()
live = source.select(F.from_json(F.col("value").cast("string"), schema).alias("r")).select("r.*").withColumn("event_time", F.to_timestamp("event_time")).withColumn("month", F.month("event_time"))
joined = live.join(F.broadcast(profile), ["country", "city", "month"], "inner")
checks = joined.select("event_time", "city", "country", "temperature", "windspeed", "temp_mean", "wind_mean", "wind_std", "alert_probabilities", "wind_alert_level", "heat_alert_level")
has_live_alert = F.col("wind_alert_level").isin("level_1", "level_2") | F.col("heat_alert_level").isin("level_1", "level_2")
temperature = checks.filter(F.abs(F.col("temperature") - F.col("temp_mean")) > 5).select(
    "event_time", "city", "country", F.lit("temperature").alias("variable"),
    F.col("temperature").alias("observed_value"), F.col("temp_mean").alias("expected_value"),
    F.lit("temperature_deviation").alias("anomaly_type"))
wind = checks.filter(F.col("windspeed") > F.col("wind_mean") + 2 * F.col("wind_std")).select(
    "event_time", "city", "country", F.lit("windspeed").alias("variable"),
    F.col("windspeed").alias("observed_value"), F.col("wind_mean").alias("expected_value"),
    F.lit("high_wind").alias("anomaly_type"))
# A surprising alert-frequency mismatch is flagged when the live alert disagrees
# strongly with the historical monthly alert probability (<10% or >90%).
alerts = checks.filter((has_live_alert & (F.col("alert_probabilities") < 0.1)) |
                       (~has_live_alert & (F.col("alert_probabilities") > 0.9))).select(
    "event_time", "city", "country", F.lit("alert_frequency").alias("variable"),
    has_live_alert.cast("double").alias("observed_value"), F.col("alert_probabilities").alias("expected_value"),
    F.lit("alert_probability_deviation").alias("anomaly_type"))
output = temperature.unionByName(wind).unionByName(alerts).withColumn("is_anomaly", F.lit(True))

def publish(batch, batch_id):
    if batch.rdd.isEmpty(): return
    kafka = batch.select(F.to_json(F.struct("*")).alias("value"))
    kafka.selectExpr("CAST(value AS STRING)").write.format("kafka").option("kafka.bootstrap.servers", BOOTSTRAP).option("topic", "weather_anomalies").save()
    dated = batch.withColumn("year", F.year("event_time")).withColumn("month", F.month("event_time"))
    frontend = FRONTEND_OUTPUT
    if os.path.isdir(frontend):
        target = os.path.join(frontend, "anomalies.json")
        previous = []
        if os.path.exists(target):
            try:
                with open(target, encoding="utf-8") as src: previous = json.load(src)
            except (ValueError, OSError): previous = []
        previous.extend(json.loads(row) for row in batch.toJSON().collect())
        temp = target + ".tmp"
        with open(temp, "w", encoding="utf-8") as out: json.dump(previous[-500:], out, ensure_ascii=False)
        os.replace(temp, target)
    for location in dated.select("country", "city").distinct().collect():
        country, city = location["country"], location["city"]
        city_batch = dated.filter((F.col("country") == country) & (F.col("city") == city))
        for period in city_batch.select("year", "month").distinct().collect():
            year, month = int(period["year"]), int(period["month"])
            period_rows = city_batch.filter((F.col("year") == year) & (F.col("month") == month)).drop("year", "month")
            city_path = f"{HDFS_ROOT}/{safe_path(country)}/{safe_path(city)}/anomalies/{year}/{month}/anomalies.json"
            period_rows.write.mode("append").json(city_path)

query = output.writeStream.foreachBatch(publish).option("checkpointLocation", "/home/jovyan/work/checkpoints/weather-anomalies").start()
query.awaitTermination()
