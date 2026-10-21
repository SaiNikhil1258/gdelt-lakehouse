"""Tests for backfill.download_one (scripts/backfill.py): resume, retry, and failure reporting.
S3 and HTTP are faked; time.sleep is patched so nothing actually waits."""
import io
import zipfile

import pytest
from botocore.exceptions import ClientError

import backfill

TS = "20261001000000"


def make_zip(content=b"data\n", members=1):
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        for i in range(members):
            z.writestr(f"f{i}.csv", content)
    return buf.getvalue()


def client_error(code, op="HeadObject"):
    return ClientError({"Error": {"Code": code, "Message": code}}, op)


class FakeS3:
    def __init__(self, exists=False, head_error=None, put_error=None):
        self.exists, self.head_error, self.put_error = exists, head_error, put_error
        self.puts = []

    def head_object(self, Bucket, Key):
        if self.head_error:
            raise self.head_error
        if not self.exists:
            raise client_error("404")
        return {}

    def put_object(self, Bucket, Key, Body):
        if self.put_error:
            raise self.put_error
        self.puts.append((Bucket, Key, Body))


class Resp:
    def __init__(self, status_code=200, content=b""):
        self.status_code, self.content = status_code, content

    def raise_for_status(self):
        if self.status_code >= 400:
            raise backfill.requests.HTTPError(f"HTTP {self.status_code}")


@pytest.fixture
def env(monkeypatch):
    """Returns a function that installs a fake S3 and a scripted sequence of HTTP responses."""
    sleeps, urls = [], []
    monkeypatch.setattr(backfill.time, "sleep", sleeps.append)

    def setup(s3, *responses):
        queue = list(responses)
        monkeypatch.setattr(backfill, "s3_client", lambda: s3)

        def get(url, timeout):
            urls.append(url)
            item = queue.pop(0)
            if isinstance(item, Exception):
                raise item
            return item

        monkeypatch.setattr(backfill.requests, "get", get)
        return sleeps, urls

    return setup


def test_file_already_in_minio_is_not_downloaded_again(env):
    s3 = FakeS3(exists=True)
    _, urls = env(s3)                                            # no HTTP response scripted: any call would crash
    result = backfill.download_one(TS, "events", 4)
    assert result.status == "already_exists"
    assert urls == []


def test_new_file_is_downloaded_unzipped_and_stored_under_stream_and_timestamp(env):
    s3 = FakeS3()
    _, urls = env(s3, Resp(content=make_zip(b"hello\n")))
    result = backfill.download_one(TS, "mentions", 4)
    assert (result.status, result.bytes_written) == ("downloaded", 6)
    assert s3.puts == [("gdelt-landing", f"mentions/{TS}.csv", b"hello\n")]
    assert urls == [f"{backfill.BASE_URL}/{TS}.mentions.CSV.zip"]


def test_404_is_retried_with_backoff_and_then_succeeds(env):
    s3 = FakeS3()
    sleeps, _ = env(s3, Resp(404), Resp(404), Resp(content=make_zip()))
    assert backfill.download_one(TS, "gkg", 4).status == "downloaded"
    assert sleeps == backfill.RETRY_BACKOFF[:2]


def test_slot_that_stays_404_is_reported_missing_not_failed(env):
    s3 = FakeS3()
    sleeps, _ = env(s3, *[Resp(404)] * 3)
    result = backfill.download_one(TS, "events", 3)
    assert result.status == "missing"
    assert len(sleeps) == 2 and s3.puts == []


def test_transient_network_error_is_retried(env):
    s3 = FakeS3()
    sleeps, _ = env(s3, backfill.requests.ConnectionError("reset"), Resp(content=make_zip()))
    assert backfill.download_one(TS, "events", 4).status == "downloaded"
    assert sleeps == [backfill.RETRY_BACKOFF[0]]


def test_network_error_on_every_attempt_is_a_failure_with_the_reason(env):
    s3 = FakeS3()
    env(s3, *[backfill.requests.ConnectionError("reset")] * 2)
    result = backfill.download_one(TS, "events", 2)
    assert result.status == "failed" and "reset" in result.error


def test_corrupt_zip_is_a_failure(env):
    s3 = FakeS3()
    env(s3, Resp(content=b"this is not a zip"))
    result = backfill.download_one(TS, "events", 1)
    assert result.status == "failed" and s3.puts == []


def test_zip_without_files_is_a_failure_not_an_empty_upload(env):
    s3 = FakeS3()
    env(s3, Resp(content=make_zip(members=0)))
    result = backfill.download_one(TS, "events", 1)
    assert result.status == "failed" and "no files" in result.error
    assert s3.puts == []


def test_minio_error_while_checking_for_the_file_is_a_failure(env):
    s3 = FakeS3(head_error=client_error("500"))
    env(s3)
    result = backfill.download_one(TS, "events", 4)
    assert result.status == "failed" and "S3 HEAD failed" in result.error


def test_upload_error_is_retried_and_then_reported(env):
    s3 = FakeS3(put_error=client_error("500", "PutObject"))
    sleeps, _ = env(s3, Resp(content=make_zip()), Resp(content=make_zip()))
    result = backfill.download_one(TS, "events", 2)
    assert result.status == "failed" and len(sleeps) == 1
