import json
import urllib.error
from email.message import Message
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from ...config import Source
from ...export_paths import ReleasesSummary
from . import export_check

REPO_A_URL = "kart@data.koordinates.com:linz/nz-airport-polygons-topo-150k"
REPO_B_URL = "kart@data.koordinates.com:linz/nz-chatham-island-airport-polygons-topo-150k"
SHARED_URL = "git@github.com:linz/topographic-source-data"


def _releases_payload(
    releases: dict[int, dict],
    *,
    config_hash: str = "cfg",
    commit_hash: str = "pipeline-sha",
) -> bytes:
    return json.dumps(
        {
            "config": config_hash,
            "commit": commit_hash,
            "dataset_id": "ds",
            "releases": {str(k): v for k, v in releases.items()},
        }
    ).encode()


def _setup_entries(monkeypatch, entries: dict[str, Source], *, releases=(66, 67), config_hash="cfg"):
    entry_map = {name: SimpleNamespace(name=name, source=src) for name, src in entries.items()}
    monkeypatch.setattr(export_check, "get_source_entry", lambda name: entry_map[name])
    monkeypatch.setattr(export_check, "get_releases", lambda: [SimpleNamespace(id=r) for r in releases])
    monkeypatch.setattr(export_check, "release_config_hash", lambda: config_hash)
    monkeypatch.setattr(export_check, "EXPORT_SUFFIX", ".parquet")


def test_get_remote_head_parses_git_ls_remote(monkeypatch):
    sha = "a" * 40
    rc = MagicMock(return_value=f"{sha}\tHEAD\n")
    monkeypatch.setattr(export_check, "run_command", rc)

    assert export_check.get_remote_head(REPO_A_URL) == sha
    rc.assert_called_once_with(["git", "ls-remote", REPO_A_URL, "HEAD"], retries=export_check.NETWORK_RETRIES)


def test_get_remote_head_raises_when_head_absent(monkeypatch):
    monkeypatch.setattr(export_check, "run_command", lambda *_, **__: "")
    with pytest.raises(RuntimeError, match="Could not resolve HEAD"):
        export_check.get_remote_head(REPO_A_URL)


def test_summary_latest_commit_returns_latest_release_commit():
    summary = ReleasesSummary.model_validate(
        {
            "config": "cfg",
            "releases": {
                "65": {"commit": None, "location": None},
                "66": {"commit": "oldsha", "location": "ds_oldsha.parquet"},
                "67": {"commit": "newsha", "location": "ds_newsha.parquet"},
            },
        }
    )
    commit, reason = export_check.summary_latest_commit(
        summary,
        expected_config_hash="cfg",
        required_release_ids={65, 66, 67},
        export_suffix=".parquet",
    )
    assert commit == "newsha"
    assert reason is None


@pytest.mark.parametrize(
    "payload, expected_reason",
    [
        ({"config": "old-cfg", "releases": {}}, "config_mismatch"),
        ({"config": "cfg", "releases": {"66": {"commit": "a", "location": "ds_a.parquet"}}}, "missing_releases"),
        (
            {
                "config": "cfg",
                "releases": {"66": {"commit": "a", "location": "ds_a.json"}, "67": {"commit": None, "location": None}},
            },
            "format_mismatch",
        ),
    ],
)
def test_summary_latest_commit_detects_stale(payload, expected_reason):
    summary = ReleasesSummary.model_validate(payload)
    commit, reason = export_check.summary_latest_commit(
        summary,
        expected_config_hash="cfg",
        required_release_ids={66, 67},
        export_suffix=".parquet",
    )
    assert commit is None
    assert reason == expected_reason


def test_check_exports_compares_remote_head_against_https_summary(monkeypatch):
    _setup_entries(
        monkeypatch,
        {
            "up_to_date": Source(url=REPO_A_URL),
            "moved_head": Source(url=REPO_B_URL),
            "missing_404": Source(url="kart@data.koordinates.com:linz/nz-missing-topo-150k"),
            "shared_ok": Source(url=SHARED_URL, dataset="shared_ok"),
            "shared_stale": Source(url=SHARED_URL, dataset="shared_stale"),
        },
        releases=(66, 67),
        config_hash="cfg",
    )

    responses = {
        "https://example.com/export/up_to_date/up_to_date.releases.json": _releases_payload(
            {66: {"commit": "a1", "location": "x_a1.parquet"}, 67: {"commit": "head_a", "location": "x_head_a.parquet"}}
        ),
        "https://example.com/export/moved_head/moved_head.releases.json": _releases_payload(
            {66: {"commit": "b1", "location": "x_b1.parquet"}, 67: {"commit": "old_b", "location": "x_old_b.parquet"}}
        ),
        "https://example.com/export/topographic-source-data/shared_ok.releases.json": _releases_payload(
            {
                66: {"commit": "s1", "location": "s_s1.parquet"},
                67: {"commit": "head_shared", "location": "s_head_shared.parquet"},
            }
        ),
        "https://example.com/export/topographic-source-data/shared_stale.releases.json": _releases_payload(
            {
                66: {"commit": "s1", "location": "s_s1.parquet"},
                67: {"commit": "old_shared", "location": "s_old_shared.parquet"},
            }
        ),
    }

    def fake_fetch(url: str) -> bytes:
        if url.endswith("missing_404.releases.json"):
            raise urllib.error.HTTPError(url, 404, "Not Found", hdrs=Message(), fp=None)
        return responses[url]

    monkeypatch.setattr(export_check, "http_fetch_bytes", fake_fetch)

    ls_remote_calls: list[str] = []
    remote_heads = {
        REPO_A_URL: "head_a",
        REPO_B_URL: "new_head_b",
        SHARED_URL: "head_shared",
    }

    def fake_get_remote_head(repo_url: str) -> str:
        ls_remote_calls.append(repo_url)
        return remote_heads[repo_url]

    monkeypatch.setattr(export_check, "get_remote_head", fake_get_remote_head)

    results = export_check.check_exports(
        ["up_to_date", "moved_head", "missing_404", "shared_ok", "shared_stale"],
        "https://example.com/export",
    )

    by_entry = {r.entry: r for r in results}
    assert by_entry["up_to_date"].needs_export is False
    assert by_entry["shared_ok"].needs_export is False

    assert by_entry["moved_head"].needs_export is True
    assert by_entry["moved_head"].reason == "commit_changed"
    assert by_entry["moved_head"].remote_head == "new_head_b"
    assert by_entry["moved_head"].summary_commit == "old_b"

    assert by_entry["missing_404"].needs_export is True
    assert by_entry["missing_404"].reason == "missing"

    assert by_entry["shared_stale"].needs_export is True
    assert by_entry["shared_stale"].reason == "commit_changed"

    # Shared repo queried only once, and missing_404 repo not queried at all.
    assert sorted(ls_remote_calls) == sorted([REPO_A_URL, REPO_B_URL, SHARED_URL])


def test_find_entries_to_export_defaults_to_cloudfront(monkeypatch):
    monkeypatch.delenv("KART_EXPORT_URL", raising=False)
    seen_urls: list[str] = []

    def fake_check(entries, url):
        seen_urls.append(url)
        return []

    monkeypatch.setattr(export_check, "check_exports", fake_check)
    assert export_check.find_entries_to_export(["a"]) == []
    assert seen_urls == ["https://d1jzh93b1t1cv.cloudfront.net/source/export/"]


def test_check_exports_rejects_s3_url():
    with pytest.raises(ValueError, match=r"HTTP\(S\)"):
        export_check.check_exports(["a"], "s3://bucket/export/")
