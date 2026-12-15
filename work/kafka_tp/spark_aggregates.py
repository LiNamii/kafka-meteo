"""Exercise 5: sliding five-minute alert and temperature aggregates."""
import os
from pyspark.sql import SparkSession, functions as F, types as T

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
spark = SparkSession.builder.appName("weather-aggregates").getOrCreate()
schema = T.StructType([T.StructField("city", T.StringType()), T.StructField("country", T.StringType()),
    T.StructField("event_time", T.StringType()), T.StructField("temperature", T.DoubleType()),
    T.StructField("windspeed", T.DoubleType()), T.StructField("wind_alert_level", T.StringType()),
    T.StructField("heat_alert_level", T.StringType())])
source = spark.readStream.format("kafka").option("kafka.bootstrap.servers", BOOTSTRAP).option("subscribe", "weather_transformed").option("startingOffsets", "latest").load()
data = source.select(F.from_json(F.col("value").cast("string"), schema).alias("r")).select("r.*").withColumn("event_time", F.to_timestamp("event_time"))
windowed = data.withWatermark("event_time", "2 minutes").groupBy(F.window("event_time", "5 minutes", "1 minute"), "country", "city").agg(
    F.avg("temperature").alias("temperature_avg"), F.min("temperature").alias("temperature_min"), F.max("temperature").alias("temperature_max"),
    F.sum(((F.col("wind_alert_level").isin("level_1", "level_2"))).cast("long")).alias("wind_alerts"),
    F.sum(((F.col("heat_alert_level").isin("level_1", "level_2"))).cast("long")).alias("heat_alerts"))
windowed = windowed.withColumn("total_alerts", F.col("wind_alerts") + F.col("heat_alerts"))
out = windowed.select(F.to_json(F.struct("*")).alias("value"))
query = (out.writeStream.format("kafka").outputMode("append")
    .option("kafka.bootstrap.servers", BOOTSTRAP).option("topic", "weather_aggregates")
    .option("checkpointLocation", "/home/jovyan/work/checkpoints/weather-aggregates-v2").start())
query.awaitTermination()
