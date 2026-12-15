"""Shared helpers for the Kafka weather TP."""
import json
import re
from datetime import datetime, timezone


def json_bytes(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


def safe_path(value):
    value = re.sub(r"[^\w.-]+", "_", str(value).strip(), flags=re.UNICODE)
    return value.strip("._") or "unknown"


def utc_now():
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def country_city_path(root, country, city):
    return f"{root.rstrip('/')}/{safe_path(country)}/{safe_path(city)}"
