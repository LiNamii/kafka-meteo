"""Exercises 4 and 5: Spark Structured Streaming transformation and windows."""
import os
from pyspark.sql import SparkSession, functions as F, types as T

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
SOURCE = os.getenv("WEATHER_SOURCE_TOPIC", "weather_stream")
TRANSFORMED = os.getenv("WEATHER_TRANSFORMED_TOPIC", "weather_transformed")

schema = T.StructType([
    T.StructField("city", T.StringType()), T.StructField("country", T.StringType()),
    T.StructField("latitude", T.DoubleType()), T.StructField("longitude", T.DoubleType()),
    T.StructField("event_time", T.StringType()), T.StructField("time", T.StringType()),
    T.StructField("temperature_2m", T.DoubleType()), T.StructField("wind_speed_10m", T.DoubleType()),
    T.StructField("weather_code", T.IntegerType()), T.StructField("precipitation", T.DoubleType()),
    T.StructField("wind_gusts_10m", T.DoubleType()), T.StructField("relative_humidity_2m", T.DoubleType()),
    T.StructField("msg", T.StringType())])

spark = SparkSession.builder.appName("weather-transform").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
raw = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", BOOTSTRAP)
       .option("subscribe", SOURCE).option("startingOffsets", "latest").load())
decoded = raw.select(F.from_json(F.col("value").cast("string"), schema).alias("r"), F.col("timestamp").alias("kafka_time"))
parsed = decoded.select("r.*", "kafka_time").withColumn("event_time", F.coalesce(
    F.to_timestamp("event_time"), F.to_timestamp("time"), F.col("kafka_time")))
wind = F.col("wind_speed_10m")
temp = F.col("temperature_2m")
transformed = (parsed.withColumn("temperature", temp).withColumn("windspeed", wind)
    .withColumn("wind_alert_level", F.when(wind < 10, "level_0").when(wind <= 20, "level_1").otherwise("level_2"))
    .withColumn("heat_alert_level", F.when(temp < 25, "level_0").when(temp <= 35, "level_1").otherwise("level_2"))
    .withColumn("weather_code", F.col("weather_code").cast("int")))
query = (transformed.select(F.to_json(F.struct("*")).alias("value"))
    .writeStream.format("kafka").outputMode("append")
    .option("kafka.bootstrap.servers", BOOTSTRAP).option("topic", TRANSFORMED)
    .option("checkpointLocation", "/home/jovyan/work/checkpoints/weather-transformed-v2")
    .start())
query.awaitTermination()
