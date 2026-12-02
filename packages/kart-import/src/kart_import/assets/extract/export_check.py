import logging
import urllib.error
from collections import Counter
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path

from pydantic import ValidationError

from ...command import run_command
from ...config import (
    DATASET_MAP,
    EXPORT_SUFFIX,
    LOOKUP_MAP,
    LOOKUP_TO_THEME_MAP,
    get_releases,
    get_source_entry,
    get_source_repo_name,
    source_of,
)
from ...env import DEFAULT_EXPORT_URL, env_export_url
from ...export_paths import ReleasesSummary, release_config_hash, releases_map_file
from ...log import log_context
from ...thread import run_in_thread_pool
from ..fetch_export import NETWORK_RETRIES, http_fetch_bytes

logger = logging.getLogger("kart_import")


@dataclass(frozen=True)
class ExportCheckResult:
    entry: str
    repo: str
    needs_export: bool
    reason: str | None = None
    remote_head: str | None = None
    summary_commit: str | None = None


def get_remote_head(repo_url: str) -> str:
    """Resolve the remote repository's current HEAD commit hash without cloning."""
    output = run_command(["git", "ls-remote", repo_url, "HEAD"], retries=NETWORK_RETRIES)
    for line in output.splitlines():
        parts = line.split()
        if len(parts) >= 2 and parts[1] == "HEAD":
            return parts[0]
    raise RuntimeError(f"Could not resolve HEAD commit from {repo_url!r}: {output!r}")


def summary_latest_commit(
    summary: ReleasesSummary,
    *,
    expected_config_hash: str,
    required_release_ids: set[int],
    export_suffix: str,
) -> tuple[str | None, str | None]:
    """Check a parsed `ReleasesSummary` against our expected config/releases/format and return
    `(latest_commit, reason)` (with `reason=None` when valid)."""
    if summary.config != expected_config_hash:
        return None, "config_mismatch"
    if any(rid not in summary.releases for rid in required_release_ids):
        return None, "missing_releases"
    if any(
        (loc := summary.releases[rid].location) is not None and not loc.endswith(export_suffix)
        for rid in required_release_ids
    ):
        return None, "format_mismatch"
    if not required_release_ids:
        return None, None
    return summary.releases[max(required_release_ids)].commit, None


def check_exports(entries: Sequence[str], base_url: str) -> list[ExportCheckResult]:
    """Compare each entry's remote git repo HEAD commit against the commit hash in its target
    HTTPS `<repo>/<entry>.releases.json` summary.

    Only queries `git ls-remote` for repos that have at least one valid HTTPS summary (missing or
    config-mismatched entries already require cloning/exporting).
    """
    if not base_url.startswith(("https://", "http://")):
        raise ValueError(f"export_check requires an HTTP(S) KART_EXPORT_URL, got {base_url!r}")
    if not base_url.endswith("/"):
        base_url += "/"
    if not entries:
        return []

    expected_config_hash = release_config_hash()
    required_release_ids = {r.id for r in get_releases()}

    entry_info: list[tuple[str, str, str]] = []
    for name in entries:
        entry = get_source_entry(name)
        entry_info.append((name, get_source_repo_name(entry), source_of(entry).url))

    def fetch_summary(item: tuple[str, str, str]) -> tuple[str, str, str, str | None, str | None]:
        name, repo, url = item
        rel_name = releases_map_file(Path(), name).name
        try:
            raw = http_fetch_bytes(f"{base_url}{repo}/{rel_name}")
        except urllib.error.HTTPError as exc:
            if exc.code in (403, 404):
                return name, repo, url, None, "missing"
            raise
        try:
            summary = ReleasesSummary.model_validate_json(raw)
        except ValidationError:
            return name, repo, url, None, "invalid_releases_json"
        summary_commit, reason = summary_latest_commit(
            summary,
            expected_config_hash=expected_config_hash,
            required_release_ids=required_release_ids,
            export_suffix=EXPORT_SUFFIX,
        )
        return name, repo, url, summary_commit, reason

    summaries = run_in_thread_pool(
        func=fetch_summary,
        items=entry_info,
        trace_items=False,
    )

    # Resolve remote HEAD once per unique repo that still needs a commit comparison.
    repos_to_query: dict[str, str] = {}
    for _, repo, url, _, reason in summaries:
        if reason is None and repo not in repos_to_query:
            repos_to_query[repo] = url

    repo_heads: dict[str, str] = {}
    if repos_to_query:
        head_pairs = run_in_thread_pool(
            func=lambda item: (item[0], get_remote_head(item[1])),
            items=list(repos_to_query.items()),
            trace_items=False,
        )
        repo_heads = dict(head_pairs)

    results: list[ExportCheckResult] = []
    for name, repo, _, summary_commit, reason in summaries:
        if reason is not None:
            results.append(ExportCheckResult(entry=name, repo=repo, needs_export=True, reason=reason))
            continue
        remote_head = repo_heads[repo]
        if summary_commit != remote_head:
            results.append(
                ExportCheckResult(
                    entry=name,
                    repo=repo,
                    needs_export=True,
                    reason="commit_changed",
                    remote_head=remote_head,
                    summary_commit=summary_commit,
                )
            )
        else:
            results.append(
                ExportCheckResult(
                    entry=name,
                    repo=repo,
                    needs_export=False,
                    remote_head=remote_head,
                    summary_commit=summary_commit,
                )
            )
    return results


def find_entries_to_export(entries: Sequence[str], base_url: str | None = None) -> list[str]:
    """Return the subset of `entries` whose remote git HEAD differs from the target HTTPS summary
    (or whose HTTPS summary is missing/stale)."""
    resolved_url = base_url or env_export_url() or DEFAULT_EXPORT_URL

    results = check_exports(entries, resolved_url)
    needed = [r for r in results if r.needs_export]
    up_to_date = len(results) - len(needed)
    repos_to_clone = sorted({r.repo for r in needed})
    reasons = dict(Counter(r.reason for r in needed if r.reason))

    logger.info(
        "export_check",
        extra={
            "url": resolved_url,
            "total": len(results),
            "up_to_date": up_to_date,
            "to_export": len(needed),
            "repos_to_clone": len(repos_to_clone),
            "reasons": reasons,
        },
    )
    for r in needed:
        logger.debug(
            "entry needs export",
            extra={
                "dataset": r.entry,
                "repo": r.repo,
                "reason": r.reason,
                "remote_head": r.remote_head,
                "summary_commit": r.summary_commit,
            },
        )

    return [r.entry for r in needed]


if __name__ == "__main__":
    import sys

    entries = sys.argv[1:] or (
        list(DATASET_MAP) + [lookup for lookup in LOOKUP_TO_THEME_MAP if LOOKUP_MAP[lookup].theme is None]
    )
    with log_context(action="export_check"):
        needed = find_entries_to_export(entries)
    for name in needed:
        print(name)
