import json
from S1_Fake_producer import options, read_config


def receive(client, topic, count):
    try:
        client.subscribe([topic])
        for _ in range(count):
            message = client.poll(10)
            if message is None:
                raise TimeoutError("No event received within 10 seconds")
            if message.error():
                raise RuntimeError(message.error())
            event = json.loads(message.value())
            print(event["productid"], event["price"])
    finally:
        client.close()


if __name__ == "__main__":
    args = options("Preview synthetic orders")
    from confluent_kafka import Consumer

    config = read_config(args.config)
    config.update({"group.id": "order-preview", "auto.offset.reset": "earliest",
                   "enable.auto.commit": False})
    receive(Consumer(config), args.topic, args.count)
