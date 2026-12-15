"""Exercise 7: consume transformed Kafka messages and append them to HDFS."""
import json
import os
from pyspark.sql import SparkSession, functions as F, types as T
from common import safe_path

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
HDFS_ROOT = os.getenv("HDFS_ROOT", "/hdfs-data")
FRONTEND_OUTPUT = os.getenv("FRONTEND_OUTPUT", "/home/jovyan/frontend")

schema = T.StructType([
    T.StructField("city", T.StringType()),
    T.StructField("country", T.StringType()),
    T.StructField("latitude", T.DoubleType()),
    T.StructField("longitude", T.DoubleType()),
    T.StructField("event_time", T.StringType()),
    T.StructField("time", T.StringType()),
    T.StructField("temperature_2m", T.DoubleType()),
    T.StructField("wind_speed_10m", T.DoubleType()),
    T.StructField("weather_code", T.IntegerType()),
    T.StructField("precipitation", T.DoubleType()),
    T.StructField("wind_gusts_10m", T.DoubleType()),
    T.StructField("relative_humidity_2m", T.DoubleType()),
    T.StructField("kafka_time", T.TimestampType()),
    T.StructField("temperature", T.DoubleType()),
    T.StructField("windspeed", T.DoubleType()),
    T.StructField("wind_alert_level", T.StringType()),
    T.StructField("heat_alert_level", T.StringType()),
    T.StructField("alert_count", T.IntegerType()),
    T.StructField("msg", T.StringType()),
])

spark = SparkSession.builder.appName("weather-hdfs-alerts").getOrCreate()
spark.sparkContext._jsc.hadoopConfiguration().set("fs.defaultFS", "hdfs://namenode:9000")

source = (spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", BOOTSTRAP)
    .option("subscribe", "weather_transformed")
    .option("startingOffsets", "latest")
    .load())
alerts = (source.select(F.from_json(F.col("value").cast("string"), schema).alias("r"))
    .select("r.*").filter(F.col("city").isNotNull() & F.col("country").isNotNull()))


def append_alerts(batch, batch_id):
    if batch.rdd.isEmpty():
        return
    rows = [json.loads(row) for row in batch.toJSON().collect()]
    jvm = spark._jvm
    conf = spark.sparkContext._jsc.hadoopConfiguration()
    for location in batch.select("country", "city").distinct().collect():
        country, city = location["country"], location["city"]
        path = jvm.org.apache.hadoop.fs.Path(
            f"{HDFS_ROOT}/{safe_path(country)}/{safe_path(city)}/alerts.json")
        fs = path.getFileSystem(conf)
        stream = fs.append(path) if fs.exists(path) else fs.create(path, False)
        try:
            city_rows = (batch.filter((F.col("country") == country) & (F.col("city") == city))
                .toJSON().collect())
            for row in city_rows:
                stream.write(bytearray((row + "\n").encode("utf-8")))
        finally:
            stream.close()
    if os.path.isdir(FRONTEND_OUTPUT):
        target = os.path.join(FRONTEND_OUTPUT, "dashboard_data.json")
        previous = []
        if os.path.exists(target):
            try:
                with open(target, encoding="utf-8-sig") as src:
                    previous = json.load(src)
            except (ValueError, OSError):
                previous = []
        if not isinstance(previous, list):
            previous = []
        previous.extend(rows)
        temp = target + ".tmp"
        with open(temp, "w", encoding="utf-8") as out:
            json.dump(previous[-500:], out, ensure_ascii=False, allow_nan=False)
        os.replace(temp, target)


query = (alerts.writeStream.foreachBatch(append_alerts)
    .option("checkpointLocation", "/home/jovyan/work/checkpoints/weather-hdfs-alerts-v2")
    .start())
query.awaitTermination()
