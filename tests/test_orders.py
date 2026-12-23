import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from S1_Fake_producer import read_config, send
from consumer import receive


class TestOrders(unittest.TestCase):
    def test_config(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "client.properties"
            path.write_text("# test\nbootstrap.servers = localhost:9092\nkey=a=b")
            self.assertEqual(read_config(path)["key"], "a=b")
            path.write_text("invalid")
            with self.assertRaises(ValueError):
                read_config(path)

    def test_key_and_payload(self):
        client = Mock()
        client.flush.return_value = 0
        event = dict(email="a@example.org", name="Sample")
        send(client, "demo", [event])
        args = client.produce.call_args.kwargs
        self.assertEqual(args["key"], "a@example.org:Sample")
        self.assertEqual(json.loads(args["value"]), event)

    def test_delivery_failure(self):
        client = Mock()
        client.produce.side_effect = lambda topic, **kw: kw["on_delivery"]("failed", None)
        client.flush.return_value = 0
        with self.assertRaises(RuntimeError):
            send(client, "demo", [dict(email="a", name="b")])

    def test_timeout_closes_consumer(self):
        client = Mock()
        client.poll.return_value = None
        with self.assertRaises(TimeoutError):
            receive(client, "demo", 1)
        client.close.assert_called_once()

    @patch("builtins.print")
    def test_preview(self, output):
        client = Mock()
        client.poll.return_value.error.return_value = None
        client.poll.return_value.value.return_value = b'{"productid":"P002","price":12}'
        receive(client, "demo", 1)
        output.assert_called_once_with("P002", 12)
        client.close.assert_called_once()
