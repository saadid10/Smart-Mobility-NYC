"""Offline checks for D01; no TLC network access."""

import importlib.util
from pathlib import Path
import sys
import tempfile
import unittest

import pyarrow as pa
import pyarrow.parquet as pq

spec = importlib.util.spec_from_file_location("download_data", Path(__file__).with_name("download_data.py"))
module = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = module
spec.loader.exec_module(module)


class FakeResponse:
    def __init__(self, payload: bytes, url: str):
        self.payload = payload
        self.url = url
        self.headers = {"Content-Length": str(len(payload))}

    def raise_for_status(self):
        pass

    def iter_content(self, chunk_size):
        for start in range(0, len(self.payload), chunk_size):
            yield self.payload[start:start + chunk_size]

    def __enter__(self):
        return self

    def __exit__(self, *_):
        pass


class FakeSession:
    def __init__(self, payload, url):
        self.payload, self.url = payload, url

    def get(self, *_args, **_kwargs):
        return FakeResponse(self.payload, self.url)


class DownloadTest(unittest.TestCase):
    def test_official_url_and_explicit_month(self):
        with self.assertRaises(ValueError):
            module.fetch_official_links(None, None)
        with self.assertRaises(ValueError):
            module.fetch_official_links(None, "2026-13")
        with self.assertRaises(RuntimeError):
            module.require_official_url("https://example.com/file.parquet")
        module.require_official_url("https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2026-09.parquet")

    def test_download_validates_and_never_overwrites(self):
        with tempfile.TemporaryDirectory() as tmp:
            source = Path(tmp) / "source.parquet"
            pq.write_table(pa.table({"value": [1, 2]}), source)
            payload = source.read_bytes()
            target = Path(tmp) / "target.parquet"
            url = "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2026-09.parquet"
            remote = module.RemoteFileInfo(url, len(payload), None)
            module.download_file_streaming(FakeSession(payload, url), remote, target)
            self.assertEqual(module.file_facts(target, "yellow_taxi")["row_count"], 2)
            self.assertEqual(module.sha256_file(target), module.sha256_file(source))
            with self.assertRaises(FileExistsError):
                module.download_file_streaming(FakeSession(payload, url), remote, target)
            self.assertFalse(target.with_suffix(".parquet.part").exists())

    def test_invalid_parquet_is_not_published(self):
        with tempfile.TemporaryDirectory() as tmp:
            target = Path(tmp) / "invalid.parquet"
            url = "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2026-09.parquet"
            with self.assertRaises(RuntimeError):
                module.download_file_streaming(FakeSession(b"invalid", url),
                                               module.RemoteFileInfo(url, 7, None), target)
            self.assertFalse(target.exists())

    def test_manifest_is_exclusive(self):
        with tempfile.TemporaryDirectory() as tmp:
            old = module.MANIFEST_DIR
            module.MANIFEST_DIR = Path(tmp)
            try:
                path = module.write_manifest("2026-09", [{"source_id": "synthetic"}])
                self.assertIn('"requested_month": "2026-09"', path.read_text(encoding="utf-8"))
                with self.assertRaises(FileExistsError):
                    module.write_manifest("2026-09", [])
            finally:
                module.MANIFEST_DIR = old


if __name__ == "__main__":
    unittest.main()
