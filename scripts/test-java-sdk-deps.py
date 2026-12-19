"""Offline failure cases for the locked CI downloads."""
import io
import json
from pathlib import Path
import runpy
import tempfile
import unittest
from unittest.mock import patch
import urllib.error

ROOT = Path(__file__).resolve().parents[1]
DEPS = runpy.run_path(str(ROOT / "scripts/prepare-java-sdk-deps.py"))
ARTIFACT = json.loads((ROOT / "sdk/java/dependency-lock.json").read_bytes())["artifacts"][0]


class Response(io.BytesIO):
    def __init__(self, data, url):
        super().__init__(data)
        self.url = url

    def geturl(self):
        return self.url


class DependencyTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.output = Path(directory.name)
        self.urls = []

    def fetch(self, *outcomes, **updates):
        remaining = iter(outcomes)

        def open_request(request, timeout):
            self.urls.append(request.full_url)
            result = next(remaining)
            if type(result) is int:
                raise urllib.error.HTTPError(request.full_url, result, "fixture", {}, None)
            return Response(result, request.full_url)

        artifact = dict(ARTIFACT, size=3, sha256="ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad")
        artifact.update(updates)
        with patch("urllib.request.build_opener") as opener:
            opener.return_value.open.side_effect = open_request
            DEPS["fetch"](self.output, artifact)

    def test_rate_limit_mirror_and_cache(self):
        self.fetch(429, b"abc")
        self.fetch()
        self.assertEqual(self.urls, [
            ARTIFACT["url"],
            ARTIFACT["url"].replace("repo1.maven.org", "maven-central.storage-download.googleapis.com"),
        ])
        self.assertEqual((self.output / ARTIFACT["name"]).read_bytes(), b"abc")

    def test_mirror_lag_and_final_origin(self):
        self.fetch(503, 404, b"abc")
        self.assertEqual(self.urls[-1], ARTIFACT["url"].replace("repo1.maven.org", "repo.maven.apache.org"))

    def test_no_unverified_output_or_retry_after_integrity_error(self):
        for data in [b"abd", b"abcx"]:
            with self.assertRaisesRegex(SystemExit, "integrity mismatch"):
                self.fetch(429, data)
            self.assertEqual(list(self.output.iterdir()), [])
        with self.assertRaisesRegex(SystemExit, "unavailable"):
            self.fetch(429, 429, 429)
        self.assertEqual(list(self.output.iterdir()), [])

    def test_bad_cache_and_unapproved_origin_never_download(self):
        with self.assertRaisesRegex(SystemExit, "not canonical"):
            self.fetch(url="https://example.invalid/fake.jar")
        (self.output / ARTIFACT["name"]).write_bytes(b"bad")
        with self.assertRaisesRegex(SystemExit, "corrupt"):
            self.fetch()
        self.assertFalse(self.urls)

    def test_reject_redirect_and_permanent_http_error(self):
        with self.assertRaisesRegex(SystemExit, "redirected"):
            DEPS["NoRedirect"]().redirect_request(None, None, 302, "", {}, "https://example.invalid/")
        with self.assertRaises(urllib.error.HTTPError):
            self.fetch(403)
        self.assertEqual(self.urls, [ARTIFACT["url"]])


if __name__ == "__main__":
    unittest.main()
