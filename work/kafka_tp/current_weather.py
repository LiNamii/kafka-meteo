"""Exercises 3 and 6: poll current conditions for a geocoded city."""
import argparse
import time
import requests
from kafka import KafkaProducer
from common import json_bytes, utc_now

GEO = "https://geocoding-api.open-meteo.com/v1/search"
WEATHER = "https://api.open-meteo.com/v1/forecast"


def geocode(city, country):
    response = requests.get(GEO, params={"name": city, "count": 10, "language": "en", "format": "json"}, timeout=20)
    response.raise_for_status()
    results = response.json().get("results", [])
    matches = [r for r in results if not country or r.get("country", "").casefold() == country.casefold()]
    if not matches:
        raise ValueError(f"No geocoding result for city={city!r}, country={country!r}")
    return matches[0]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("city", nargs="?", help="Nom de ville ; optionnel si latitude et longitude sont fournies")
    parser.add_argument("--latitude", type=float)
    parser.add_argument("--longitude", type=float)
    parser.add_argument("--name", default="", help="Nom affiché avec les coordonnées")
    parser.add_argument("--country", default="")
    parser.add_argument("--interval", type=int, default=60)
    parser.add_argument("--bootstrap", default="kafka:9092")
    args = parser.parse_args()
    if (args.latitude is None) != (args.longitude is None):
        parser.error("--latitude et --longitude doivent être utilisés ensemble")
    if args.latitude is not None:
        location = {"name": args.name or args.city or "unknown", "country": args.country or "Unknown",
                    "latitude": args.latitude, "longitude": args.longitude}
    elif args.city:
        location = geocode(args.city, args.country)
    else:
        parser.error("indique une ville ou --latitude et --longitude")
    country = location.get("country", args.country or "Unknown")
    producer = KafkaProducer(bootstrap_servers=args.bootstrap, value_serializer=json_bytes,
                             key_serializer=lambda k: k.encode("utf-8"))
    params = {"latitude": location["latitude"], "longitude": location["longitude"],
              "current": "temperature_2m,relative_humidity_2m,apparent_temperature,is_day,precipitation,rain,showers,snowfall,weather_code,cloud_cover,pressure_msl,surface_pressure,wind_speed_10m,wind_direction_10m,wind_gusts_10m",
              "wind_speed_unit": "ms", "timezone": "UTC"}
    try:
        while True:
            response = requests.get(WEATHER, params=params, timeout=30)
            response.raise_for_status()
            current = response.json().get("current")
            if not current:
                raise ValueError("Open-Meteo response has no current conditions")
            record = {"city": location["name"], "country": country,
                      "latitude": location["latitude"], "longitude": location["longitude"],
                      "event_time": current.get("time", utc_now()), "source": "open-meteo", **current}
            producer.send("weather_stream", key=f"{country}/{location['name']}", value=record).get(timeout=30)
            print(record)
            time.sleep(max(1, args.interval))
    except KeyboardInterrupt:
        pass
    finally:
        producer.flush()
        producer.close()


if __name__ == "__main__":
    main()
