import os
from pathlib import Path


def env_transform_format() -> str:
    """Output format for the working/transform intermediates.

    KART_TRANSFORM_FORMAT=parquet|geojson (default parquet). GeoParquet is far
    faster/smaller; set geojson for local dev when you want human-readable
    intermediates:

        export KART_TRANSFORM_FORMAT=geojson
    """
    fmt = os.getenv("KART_TRANSFORM_FORMAT", "parquet").lower()
    if fmt not in ("parquet", "geojson"):
        raise ValueError(f"KART_TRANSFORM_FORMAT must be 'parquet' or 'geojson', got {fmt!r}")
    return fmt


def env_export_format() -> str:
    """Output format for the per-commit source exports, the input to transform.

    KART_EXPORT_FORMAT=parquet|geojson (default parquet). GeoParquet exports and reads back far
    faster than GeoJSON for a large dataset; set geojson for local dev when you want
    human-readable exports, or if your `kart` binary doesn't support Parquet export:

        export KART_EXPORT_FORMAT=geojson
    """
    fmt = os.getenv("KART_EXPORT_FORMAT", "parquet").lower()
    if fmt not in ("parquet", "geojson"):
        raise ValueError(f"KART_EXPORT_FORMAT must be 'parquet' or 'geojson', got {fmt!r}")
    return fmt


def env_theme_format() -> str:
    """Output format for the merged per-theme releases, the input to `kart import`.

    KART_THEME_FORMAT=fgb|geojson (default fgb). FlatGeobuf declares each column's type, so
    kart records the type the pipeline intends. Set geojson for local dev when you want a
    human-readable merge:

        export KART_THEME_FORMAT=geojson

    Dev only: GeoJSON carries no types, so kart auto-detects them from the JSON text.
    Don't import a repo built this way into anywhere that matters.
    """
    fmt = os.getenv("KART_THEME_FORMAT", "fgb").lower()
    if fmt not in ("fgb", "geojson"):
        raise ValueError(f"KART_THEME_FORMAT must be 'fgb' or 'geojson', got {fmt!r}")
    return fmt


def env_themes() -> set[str] | None:
    """
    Limit the number of themes to be processed and loaded based off a comma separated env var

    KART_IMPORT_THEME=airport,vegetation
    """
    base_themes = os.getenv("KART_IMPORT_THEME", None)
    if base_themes is None:
        return None
    return set(t.strip() for t in base_themes.lower().split(","))


def env_releases() -> set[str] | None:
    """
    Limit the number of releases to be processed and loaded based off a comma separated env var

    KART_IMPORT_RELEASE=66,65,64
    """
    base_releases = os.getenv("KART_IMPORT_RELEASE", None)
    if base_releases is None:
        return None
    return set(t.strip() for t in base_releases.lower().split(","))


def env_source_dir_override() -> str | None:
    """Override where source repo clones are kept (bypassing the default `data/source/` under
    this package), e.g. to keep large, persistent clones on a separate disk shared across worktrees.

    KART_SOURCE_DIR=/path/to/source (default: `data/source/` under this package). Returns None
    when unset, i.e. use the default. Not required to already exist -- `clone_repo` creates it.

        export KART_SOURCE_DIR=~/data/kart-source
    """
    return os.getenv("KART_SOURCE_DIR")


def env_schema_dir_override() -> str | None:
    """Override the root `schema_dir` resolves a schema version against (bypassing the repo's
    real ``schema/`` root), e.g. for a test fixture.

    KART_SCHEMA_DIR=/path/to/schema (default: the repo's ``schema/`` dir). Returns None
    when unset, i.e. use the default. A set-but-missing path is an operator config error
    (it would otherwise silently make every theme report "no schema" and disable the check),
    so it is rejected here.

        export KART_SCHEMA_DIR=/tmp/schemas
    """
    base = os.getenv("KART_SCHEMA_DIR")
    if base is not None and not Path(base).is_dir():
        raise FileNotFoundError(f"KART_SCHEMA_DIR is set but not a directory: {base!r}")
    return base


def env_schema_check_mode() -> str:
    """Behaviour of the static theme schema check run by the `schema_check` rule.

    KART_SCHEMA_CHECK=warn|strict|off (default warn):
    ``warn`` logs problems and continues
    ``strict`` raises
    ``off`` skips the check entirely

        export KART_SCHEMA_CHECK=strict
    """
    mode = os.getenv("KART_SCHEMA_CHECK", "warn").lower()
    if mode not in ("warn", "strict", "off"):
        raise ValueError(f"KART_SCHEMA_CHECK must be 'warn', 'strict' or 'off', got {mode!r}")
    return mode


def env_push_to_master() -> bool:
    """
    Push the built target repo to `master` instead of a release-named branch.

    KART_PUSH_MASTER=true
    """
    return os.getenv("KART_PUSH_MASTER", "false").lower() == "true"


def env_push_force() -> bool:
    """
    Force-push the built target repo (combine with KART_PUSH_MASTER for a destructive full reload).

    KART_PUSH_FORCE=true
    """
    return os.getenv("KART_PUSH_FORCE", "false").lower() == "true"


DEFAULT_EXPORT_URL = "https://d1jzh93b1t1cv.cloudfront.net/source/export/"


def env_export_url() -> str | None:
    """
    Remote base URL (`https://...` or `s3://...`) hosting the `data/export/` tree produced by
    `extract_all`. Defaults to `https://d1jzh93b1t1cv.cloudfront.net/source/export/`.

    When set (the default):
    - Stage 1 (`extract_all` / `extract_<repo>`) compares each entry's remote git HEAD against
      `<repo>/<entry>.releases.json` here and only clones/extracts missing or changed entries.
    - Stage 2 (`process_all` / `process_<repo>`) fetches `<repo>/<entry>.releases.json` from here
      and downloads only the per-commit parquets (and schema sidecars) needed by the configured
      releases that are not already present locally -- with no source clones required.

    Set `KART_EXPORT_URL=""` or `KART_EXPORT_URL=local` to disable remote checking/fetching and
    clone/export locally from Kart instead.

        export KART_EXPORT_URL=https://d1jzh93b1t1cv.cloudfront.net/source/export/
        export KART_EXPORT_URL=s3://linz-topography-nonprod/source/export/
        export KART_EXPORT_URL=local
    """
    url = os.getenv("KART_EXPORT_URL")
    if url is None:
        return DEFAULT_EXPORT_URL
    url = url.strip()
    if not url or url.lower() == "local":
        return None
    if not url.startswith(("https://", "http://", "s3://")):
        raise ValueError(f"KART_EXPORT_URL must start with 'https://', 'http://', or 's3://', got {url!r}")
    if not url.endswith("/"):
        url += "/"
    return url


def env_schema_host() -> str:
    """
    Public URL the schema package's JSON schemas are published under, as synced by
    `.github/workflows/deploy-schema.yml`. Used to populate a dataset's `linz_schema` kart meta item.

    SCHEMA_HOST_URL=https://d1jzh93b1t1cv.cloudfront.net/schema/
    """
    base_url = os.getenv("SCHEMA_HOST_URL", "https://d1jzh93b1t1cv.cloudfront.net/schema/")
    if not base_url.endswith("/"):
        base_url += "/"
    return base_url


def env_thread_count() -> int:
    """
    Number of worker threads used for parallel operations (export, bundle, theme merge, transform).

    KART_IMPORT_THREAD_COUNT=4 (default 4)

        export KART_IMPORT_THREAD_COUNT=8
    """
    return int(os.getenv("KART_IMPORT_THREAD_COUNT", "4"))


def env_commit_split_bytes() -> int:
    """Max new pack bytes one linearised commit may introduce before it's split into several
    same-release commits, so `kart_push_repo`'s per-commit pushes never alone exceed GitHub's
    push pack limit (see `kart_import.git.linearise`).

    KART_COMMIT_SPLIT_BYTES=1500000000 (default 1.5 GB)

        export KART_COMMIT_SPLIT_BYTES=500000000
    """
    return int(os.getenv("KART_COMMIT_SPLIT_BYTES", "1500000000"))
