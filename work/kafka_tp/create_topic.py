"""Exercise 1: create weather_stream and publish a sample message."""
import argparse
from kafka import KafkaAdminClient, KafkaProducer
from kafka.admin import NewTopic
from common import json_bytes


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--bootstrap", default="kafka:9092")
    args = parser.parse_args()
    admin = KafkaAdminClient(bootstrap_servers=args.bootstrap)
    try:
        existing = admin.list_topics()
        if "weather_stream" not in existing:
            admin.create_topics([NewTopic("weather_stream", num_partitions=1, replication_factor=1)])
    finally:
        admin.close()
    producer = KafkaProducer(bootstrap_servers=args.bootstrap, value_serializer=json_bytes)
    try:
        producer.send("weather_stream", {"msg": "Hello Kafka"}).get(timeout=15)
    finally:
        producer.flush()
        producer.close()
    print("Topic weather_stream ready; sample sent.")


if __name__ == "__main__":
    main()
