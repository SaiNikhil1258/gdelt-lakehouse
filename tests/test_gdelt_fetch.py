"""Tests for dagster/gdelt_pipeline/gdelt_fetch.py: the 15-minute live download used by Dagster."""
import io
import zipfile

import pytest

from gdelt_pipeline import gdelt_fetch

TS = "20261020120000"
BASE = "http://data.gdeltproject.org/gdeltv2"


def make_zip(content=b"a\tb\n", name="x.csv"):
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr(name, content)
    return buf.getvalue()


class Resp:
    def __init__(self, status_code=200, content=b"", text=""):
        self.status_code, self.content, self.text = status_code, content, text

    def raise_for_status(self):
        if self.status_code >= 400:
            raise gdelt_fetch.requests.HTTPError(f"HTTP {self.status_code}")


class Client:
    def __init__(self):
        self.puts = []

    def put_object(self, Bucket, Key, Body):
        self.puts.append((Bucket, Key, Body))


@pytest.fixture
def sleeps(monkeypatch):
    calls = []
    monkeypatch.setattr(gdelt_fetch.time, "sleep", calls.append)
    return calls


def script_responses(monkeypatch, *responses):
    queue, urls = list(responses), []

    def get(url, timeout):
        urls.append(url)
        return queue.pop(0)

    monkeypatch.setattr(gdelt_fetch.requests, "get", get)
    return urls


# --------------------------------------------------------------------------- manifest
def test_get_latest_timestamps_reads_all_three_streams(monkeypatch):
    manifest = "\n".join([
        f"100 aaa {BASE}/{TS}.export.CSV.zip",
        f"200 bbb {BASE}/{TS}.mentions.CSV.zip",
        f"300 ccc {BASE}/20261020114500.gkg.csv.zip",          # GKG can lag behind
    ])
    script_responses(monkeypatch, Resp(text=manifest))
    assert gdelt_fetch.get_latest_timestamps() == {
        "events": TS, "mentions": TS, "gkg": "20261020114500",
    }


def test_get_latest_timestamps_raises_on_http_error(monkeypatch):
    script_responses(monkeypatch, Resp(status_code=503))
    with pytest.raises(gdelt_fetch.requests.HTTPError):
        gdelt_fetch.get_latest_timestamps()


# --------------------------------------------------------------------------- fetch_and_upload
@pytest.mark.parametrize("stream, suffix", [
    ("events", "export.CSV.zip"), ("mentions", "mentions.CSV.zip"), ("gkg", "gkg.csv.zip"),
])
def test_downloads_unzips_and_uploads_to_the_landing_bucket(monkeypatch, sleeps, stream, suffix):
    urls = script_responses(monkeypatch, Resp(content=make_zip(b"row1\nrow2\n")))
    client = Client()
    assert gdelt_fetch.fetch_and_upload(TS, stream, client) is True
    assert urls == [f"{BASE}/{TS}.{suffix}"]
    assert client.puts == [("gdelt-landing", f"{stream}/{TS}.csv", b"row1\nrow2\n")]
    assert sleeps == []


def test_404_is_retried_with_growing_waits_then_succeeds(monkeypatch, sleeps):
    script_responses(monkeypatch, Resp(404), Resp(404), Resp(content=make_zip()))
    client = Client()
    assert gdelt_fetch.fetch_and_upload(TS, "gkg", client, max_retries=3, backoff_base=30) is True
    assert sleeps == [30, 60]
    assert len(client.puts) == 1


def test_persistent_404_returns_false_and_uploads_nothing(monkeypatch, sleeps):
    script_responses(monkeypatch, Resp(404), Resp(404), Resp(404))
    client = Client()
    assert gdelt_fetch.fetch_and_upload(TS, "events", client, max_retries=3, backoff_base=20) is False
    assert sleeps == [20, 40]                 # no pointless sleep after the last attempt
    assert client.puts == []


def test_s3_client_reads_credentials_from_the_environment(monkeypatch):
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "k")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "s")
    client = gdelt_fetch.s3_client()
    assert client.meta.endpoint_url == "http://minio:9000"
