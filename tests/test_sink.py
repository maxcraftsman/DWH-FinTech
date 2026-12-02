import datetime
import json
import sys
import unittest
from pathlib import Path
from unittest.mock import patch, MagicMock

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "spark"))
from clickhouse_sink import write_partition

class SinkTests(unittest.TestCase):
    def row(self, i):
        return {"transaction_id": str(i), "event_time": datetime.datetime(2026, 1, 1)}
    @patch("clickhouse_sink.urllib.request.urlopen")
    def test_bounded_chunks(self, request):
        request.return_value = MagicMock()
        write_partition((self.row(i) for i in range(7)), "demo-secret", 3)
        chunks = [c.args[0].data.decode().splitlines() for c in request.call_args_list]
        self.assertEqual(list(map(len, chunks)), [3, 3, 1])
        self.assertEqual([json.loads(r)["transaction_id"] for chunk in chunks for r in chunk],
                         [str(i) for i in range(7)])
        self.assertNotIn("demo-secret", request.call_args.args[0].full_url)
    @patch("clickhouse_sink.urllib.request.urlopen")
    def test_empty_batch(self, request):
        write_partition([], "demo-secret")
        request.assert_not_called()
    @patch("clickhouse_sink.urllib.request.urlopen", side_effect=OSError("sink unavailable"))
    def test_error_propagates(self, request):
        with self.assertRaises(OSError):
            write_partition([self.row(1)], "demo-secret")
    def test_invalid_chunk_size(self):
        with self.assertRaises(ValueError):
            write_partition([], "demo-secret", 0)

if __name__ == "__main__":
    unittest.main()
