"""Exercise 2: print messages from a topic passed on the command line."""
import argparse
import json
from kafka import KafkaConsumer


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("topic")
    parser.add_argument("--bootstrap", default="kafka:9092")
    parser.add_argument("--group", default="weather-tp-reader")
    parser.add_argument("--from-beginning", action="store_true")
    args = parser.parse_args()
    consumer = KafkaConsumer(args.topic, bootstrap_servers=args.bootstrap,
        group_id=args.group, auto_offset_reset="earliest" if args.from_beginning else "latest",
        value_deserializer=lambda b: json.loads(b.decode("utf-8")))
    print(f"Listening to {args.topic} at {args.bootstrap}; Ctrl+C to stop")
    try:
        for record in consumer:
            print(json.dumps(record.value, ensure_ascii=False))
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
