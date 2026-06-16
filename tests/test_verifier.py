"""Tests for the Verifier component."""

from src.verifier import Verifier


def test_diff_checksums_perfect_match():
    """Verify no issues reported when source and lake match."""
    verifier = Verifier()

    source = [
        {"cursor": "1", "checksum": "abc"},
        {"cursor": "2", "checksum": "def"},
    ]
    lake = [
        {"cursor": "1", "checksum": "abc"},
        {"cursor": "2", "checksum": "def"},
    ]

    report = verifier.diff_checksums(source, lake)

    assert report["checksum_ok"] is True
    assert report["source_count"] == 2
    assert report["lake_count"] == 2
    assert report["matched_rows"] == 2
    assert len(report["missing_rows"]) == 0
    assert len(report["corrupted_rows"]) == 0


def test_diff_checksums_missing_rows():
    """Verify missing rows in lake are detected."""
    verifier = Verifier()

    source = [
        {"cursor": "1", "checksum": "abc"},
        {"cursor": "2", "checksum": "def"},
        {"cursor": "3", "checksum": "ghi"},
    ]
    lake = [
        {"cursor": "1", "checksum": "abc"},
        {"cursor": "3", "checksum": "ghi"},
    ]

    report = verifier.diff_checksums(source, lake)

    assert report["checksum_ok"] is False
    assert report["missing_rows"] == ["2"]


def test_diff_checksums_corrupted_rows():
    """Verify checksum mismatches are detected."""
    verifier = Verifier()

    source = [
        {"cursor": "1", "checksum": "abc"},
        {"cursor": "2", "checksum": "def"},
    ]
    lake = [
        {"cursor": "1", "checksum": "abc"},
        {"cursor": "2", "checksum": "xyz"},  # Different checksum
    ]

    report = verifier.diff_checksums(source, lake)

    assert report["checksum_ok"] is False
    assert report["corrupted_rows"] == ["2"]


def test_diff_checksums_extra_rows():
    """Verify extra rows in lake are detected."""
    verifier = Verifier()

    source = [
        {"cursor": "1", "checksum": "abc"},
    ]
    lake = [
        {"cursor": "1", "checksum": "abc"},
        {"cursor": "2", "checksum": "def"},
    ]

    report = verifier.diff_checksums(source, lake)

    assert report["checksum_ok"] is False
    assert report["extra_rows"] == ["2"]


def test_write_report(tmp_path):
    """Verify report is written as valid JSON."""
    verifier = Verifier()

    report = verifier.diff_checksums([], [])
    report_path = verifier.write_report("test_table", report)

    import json
    with open(report_path) as f:
        loaded = json.load(f)

    assert loaded["checksum_ok"] is True
    assert "verification_time" in loaded
