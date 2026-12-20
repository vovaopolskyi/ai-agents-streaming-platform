import json
from pathlib import Path

import pytest

from streaming_platform.storage.config import S3Config
from streaming_platform.storage.reconcile import (
    load_expected_event_ids,
    reconcile_event_ids,
    reconcile_s3_output,
)
from streaming_platform.storage.s3 import S3StorageError


class _FakeHTTPResponse:
    def __init__(self, body: bytes, status: int = 200) -> None:
        self._body = body
        self.status = status
        self.headers: dict[str, str] = {}

    def __enter__(self) -> "_FakeHTTPResponse":
        return self

    def __exit__(self, *args: object) -> None:
        return None

    def read(self) -> bytes:
        return self._body


def test_load_expected_event_ids_reads_valid_fixture():
    ids = load_expected_event_ids(Path("tests/fixtures/valid_events.json"))
    assert ids == [
        "11111111-1111-4111-8111-111111111111",
        "22222222-2222-4222-8222-222222222222",
        "33333333-3333-4333-8333-333333333333",
    ]


def test_reconcile_event_ids_detects_match_missing_duplicates_and_unexpected():
    matched = reconcile_event_ids(["e1", "e2"], ["e2", "e1"])
    assert matched.matched is True
    assert matched.missing_ids == ()
    assert matched.duplicate_ids == ()

    mismatch = reconcile_event_ids(["e1", "e2"], ["e1", "e1", "e3"])
    assert mismatch.matched is False
    assert mismatch.missing_ids == ("e2",)
    assert mismatch.duplicate_ids == ("e1",)
    assert mismatch.unexpected_ids == ("e3",)

    empty = reconcile_event_ids([], [])
    assert empty.matched is False
    assert reconcile_event_ids([], [], allow_empty=True).matched is True

    dup_expected = reconcile_event_ids(["e1", "e1"], ["e1"])
    assert dup_expected.matched is False
    assert dup_expected.expected_duplicate_ids == ("e1",)


def test_reconcile_s3_output_reads_jsonl_objects_and_rejects_malformed_lines():
    list_xml = b"""<?xml version="1.0" encoding="UTF-8"?>
    <ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
        <IsTruncated>false</IsTruncated>
        <Contents><Key>raw/dt=2026-12-01/hr=10/part-0</Key><Size>44</Size></Contents>
        <Contents><Key>raw/dt=2026-12-01/hr=10/_SUCCESS</Key><Size>0</Size></Contents>
    </ListBucketResult>"""

    def ok_opener(request, timeout: float = 10.0):
        if "list-type=2" in request.full_url:
            return _FakeHTTPResponse(list_xml)
        return _FakeHTTPResponse(b'{"event_id":"e1"}\n{"event_id":"e2"}\n')

    report = reconcile_s3_output(
        S3Config(),
        expected_ids=["e1", "e2"],
        opener=ok_opener,
    )
    assert report.matched is True
    assert report.inspected_keys == ("raw/dt=2026-12-01/hr=10/part-0",)

    def bad_json_opener(request, timeout: float = 10.0):
        if "list-type=2" in request.full_url:
            return _FakeHTTPResponse(list_xml)
        return _FakeHTTPResponse(b"{not-json}\n")

    with pytest.raises(S3StorageError, match="Malformed JSON"):
        reconcile_s3_output(S3Config(), expected_ids=["e1"], opener=bad_json_opener)

    def blank_id_opener(request, timeout: float = 10.0):
        if "list-type=2" in request.full_url:
            return _FakeHTTPResponse(list_xml)
        return _FakeHTTPResponse(b'{"event_id":"   "}\n')

    with pytest.raises(S3StorageError, match="blank 'event_id'"):
        reconcile_s3_output(S3Config(), expected_ids=["e1"], opener=blank_id_opener)

    def binary_opener(request, timeout: float = 10.0):
        if "list-type=2" in request.full_url:
            return _FakeHTTPResponse(list_xml)
        return _FakeHTTPResponse(b"\xff\xfe\x00")

    with pytest.raises(S3StorageError, match="not valid UTF-8"):
        reconcile_s3_output(S3Config(), expected_ids=["e1"], opener=binary_opener)


def test_reconcile_cli_returns_nonzero_on_mismatch(monkeypatch, tmp_path, capsys):
    dataset = tmp_path / "events.ndjson"
    dataset.write_text('{"event_id":"e1"}\n{"event_id":"e2"}\n', encoding="utf-8")

    monkeypatch.setattr(
        "streaming_platform.storage.reconcile.reconcile_s3_output",
        lambda *args, **kwargs: reconcile_event_ids(["e1", "e2"], ["e1"]),
    )
    from streaming_platform.storage import reconcile

    exit_code = reconcile.main(["--input", str(dataset)])
    out = json.loads(capsys.readouterr().out)

    assert exit_code == 1
    assert out["status"] == "mismatch"
    assert out["missing_ids"] == ["e2"]
