# Synthetic orders with Kafka

Send a small batch of synthetic e-commerce events and inspect product IDs and prices. This example covers the Kafka portion of a streaming pipeline. A Flink job is outside the current implementation.

```mermaid
flowchart LR
  A[Faker] --> B[Python producer]
  B --> C[Kafka topic]
  C --> D[Preview consumer]
```

## Try it locally

Use Python 3.11 and a running Kafka broker with an empty test topic named E-com. Run from the project root in PowerShell.

```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
if (!(Test-Path client.properties)) { Copy-Item client.properties.example client.properties }
.\.venv\Scripts\python.exe S1_Fake_producer.py --count 5
.\.venv\Scripts\python.exe consumer.py --count 5
```

The example assumes localhost:9092. For a managed broker use its librdkafka settings in a private file, one key=value per line. Pass --config and --topic to both scripts. Keep passwords out of commits and logs.

Each JSON record contains email, name, address, product, price, productid and date. The key is email:name. The producer defaults to ten events and checks delivery after a 30-second flush. The preview uses group order-preview with automatic commits disabled. It can replay earlier records and exits with an error after a ten-second idle poll.

Run `python -m unittest discover -s tests -v` for broker-free tests.

## License

The original source code and documentation are available under the [MIT License](LICENSE). This grant excludes media, presentations and third-party materials. Third-party components retain their own licenses.
