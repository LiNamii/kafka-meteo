"""Exercise 9: fetch ten years of daily history and publish raw rows to Kafka."""
import argparse
import json
from datetime import date, timedelta
from urllib.parse import urlencode
from urllib.request import urlopen
from pyspark.sql import SparkSession, types as T
from common import country_city_path

URL = "https://archive-api.open-meteo.com/v1/archive"
GEO = "https://geocoding-api.open-meteo.com/v1/search"


def geocode(city, country):
    with urlopen(f"{GEO}?{urlencode({'name': city, 'count': 10, 'language': 'en', 'format': 'json'})}", timeout=30) as response:
        results = json.loads(response.read().decode("utf-8")).get("results", [])
    matches = [item for item in results if not country or item.get("country", "").casefold() == country.casefold()]
    if not matches:
        raise ValueError(f"No geocoding result for city={city!r}, country={country!r}")
    return matches[0]


def main():
    p = argparse.ArgumentParser()
    p.add_argument("city")
    p.add_argument("--country", default="")
    p.add_argument("--bootstrap", default="kafka:9092")
    p.add_argument("--hdfs-root", default="/hdfs-data")
    a = p.parse_args()
    loc = geocode(a.city, a.country)
    country = loc.get("country", a.country or "Unknown")
    end = date.today() - timedelta(days=5)
    start = end - timedelta(days=3652)
    params = {"latitude": loc["latitude"], "longitude": loc["longitude"],
        "start_date": start.isoformat(), "end_date": end.isoformat(),
        "daily": "temperature_2m_mean,temperature_2m_max,temperature_2m_min,precipitation_sum,wind_speed_10m_mean,wind_speed_10m_max,wind_gusts_10m_max,weather_code",
        "wind_speed_unit": "ms", "timezone": "UTC"}
    with urlopen(f"{URL}?{urlencode(params)}", timeout=90) as response:
        daily = json.loads(response.read().decode("utf-8"))["daily"]
    rows = []
    for i, day in enumerate(daily["time"]):
        row = {"date": day, "city": loc["name"], "country": country, "source": "open-meteo-archive"}
        for key, values in daily.items():
            if key != "time": row[key] = values[i]
        rows.append(row)
    schema = T.StructType([
        T.StructField("date", T.StringType()), T.StructField("city", T.StringType()),
        T.StructField("country", T.StringType()), T.StructField("source", T.StringType()),
        T.StructField("latitude", T.DoubleType()), T.StructField("longitude", T.DoubleType()),
        T.StructField("temperature_2m_mean", T.DoubleType()), T.StructField("temperature_2m_max", T.DoubleType()),
        T.StructField("temperature_2m_min", T.DoubleType()), T.StructField("precipitation_sum", T.DoubleType()),
        T.StructField("wind_speed_10m_mean", T.DoubleType()), T.StructField("wind_speed_10m_max", T.DoubleType()),
        T.StructField("wind_gusts_10m_max", T.DoubleType()), T.StructField("weather_code", T.IntegerType()),
    ])
    spark = SparkSession.builder.appName("weather-history-ingestion").getOrCreate()
    spark.sparkContext._jsc.hadoopConfiguration().set("fs.defaultFS", "hdfs://namenode:9000")
    archive = spark.createDataFrame(rows, schema=schema)
    values = archive.selectExpr("CAST(to_json(struct(*)) AS STRING) AS value")
    (values.write.format("kafka").option("kafka.bootstrap.servers", a.bootstrap)
        .option("topic", "weather_history_raw").save())
    folder = country_city_path(a.hdfs_root, country, loc["name"])
    run_date = date.today().strftime("%Y%m%d")
    path = f"{folder}/weather_history_raw/{start.year}_{end.year}_{run_date}_spark.jsonl"
    (values.select("value").write.mode("overwrite").text(path))
    spark.stop()
    print(f"Published {len(rows)} daily rows; HDFS: {path}")


if __name__ == "__main__": main()
