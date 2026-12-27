"""Offline tests for step 8A network recovery; no TLC download."""
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

import requests
import step8a_acquire as a


class NetworkRecoveryTest(unittest.TestCase):
    def test_requests_retry_succeeds_without_curl(self):
        operation = Mock(side_effect=[requests.ConnectionError("DNS"), "ok"])
        with patch.object(a.time, "sleep") as sleep:
            self.assertEqual(a.retry_request(operation), "ok")
        self.assertEqual(operation.call_count, 2)
        sleep.assert_called_once_with(1)

    def test_head_falls_back_after_dns_failures(self):
        url = a.OFFICIAL["2026-01"]
        failure = RuntimeError("HEAD failed")
        failure.__cause__ = requests.ConnectionError("DNS")
        headers = f"HTTP/2 200\r\ncontent-length: 123\r\netag: abc\r\n\r\nCURL_EFFECTIVE_URL:{url}\n"
        with patch.object(a.d, "get_remote_metadata", side_effect=failure) as primary, \
             patch.object(a, "curl", return_value=headers) as fallback, \
             patch.object(a.time, "sleep"):
            remote = a.remote_head(None, url, "yellow_tripdata_2026-01.parquet")
        self.assertEqual(primary.call_count, 4)
        self.assertEqual(fallback.call_count, 1)
        self.assertEqual(remote.content_length, 123)
        self.assertEqual(remote.etag, "abc")

    def test_get_curl_validates_and_never_overwrites(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "yellow_tripdata_2026-01.parquet"
            url = a.OFFICIAL["2026-01"]
            remote = a.d.RemoteFileInfo(url, 4, None)
            failure = RuntimeError("GET failed")
            failure.__cause__ = requests.ConnectionError("DNS")

            def fake_curl(args):
                Path(args[args.index("--output") + 1]).write_bytes(b"data")
                return url

            with patch.object(a.d, "download_file_streaming", side_effect=failure) as primary, \
                 patch.object(a, "curl", side_effect=fake_curl), \
                 patch.object(a.d, "file_facts", return_value={"size_bytes": 4, "sha256": "synthetic"}) as facts, \
                 patch.object(a.time, "sleep"):
                self.assertEqual(a.download(None, remote, path), "curl.exe")
                self.assertEqual(path.read_bytes(), b"data")
                self.assertFalse(path.with_suffix(".parquet.part").exists())
                self.assertEqual(primary.call_count, 4)
                facts.assert_called_once()
                with self.assertRaises(FileExistsError):
                    a.download(None, remote, path)

    def test_tls_error_does_not_fall_back(self):
        url = a.OFFICIAL["2026-01"]
        failure = RuntimeError("TLS failed")
        failure.__cause__ = requests.exceptions.SSLError("certificate")
        with patch.object(a.d, "get_remote_metadata", side_effect=failure), \
             patch.object(a, "curl") as fallback:
            with self.assertRaises(RuntimeError):
                a.remote_head(None, url, "yellow_tripdata_2026-01.parquet")
            fallback.assert_not_called()


if __name__ == "__main__":
    unittest.main()
