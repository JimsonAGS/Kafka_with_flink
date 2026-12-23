"""Send synthetic orders without logging broker credentials."""
import argparse
import json
from pathlib import Path


def read_config(path="client.properties"):
    config = {}
    for number, raw in enumerate(Path(path).read_text(encoding="utf-8-sig").splitlines(), 1):
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        key, separator, value = line.partition("=")
        if not separator or not key.strip() or not value.strip():
            raise ValueError(f"Invalid property on line {number}")
        config[key.strip()] = value.strip()
    if not config.get("bootstrap.servers"):
        raise ValueError("Missing bootstrap.servers")
    return config


def order(fake):
    return dict(email=fake.safe_email(), name=fake.name(), address=fake.address(),
                product=fake.word(), price=fake.random_number(digits=5),
                productid=f"P{fake.random_int(min=1, max=10):03d}",
                date=fake.date_time_this_year().strftime("%Y-%m-%d %H:%M:%S"))


def send(producer, topic, events):
    errors = []

    def delivered(error, message):
        if error is not None:
            errors.append(error)

    for event in events:
        producer.produce(topic, key=f"{event['email']}:{event['name']}",
                         value=json.dumps(event), on_delivery=delivered)
        producer.poll(0)
    pending = producer.flush(30)
    if pending or errors:
        raise RuntimeError(f"{len(errors)} failed, {pending} pending")


def options(description):
    parser = argparse.ArgumentParser(description=description)
    parser.add_argument("--config", default="client.properties")
    parser.add_argument("--topic", default="E-com")
    parser.add_argument("--count", type=int, default=10)
    args = parser.parse_args()
    if args.count < 1:
        parser.error("--count must be positive")
    return args


if __name__ == "__main__":
    args = options("Send synthetic orders")
    from confluent_kafka import Producer
    from faker import Faker

    fake = Faker()
    producer = Producer(read_config(args.config))
    send(producer, args.topic, (order(fake) for _ in range(args.count)))
    print(f"Delivered {args.count} orders to {args.topic}")
