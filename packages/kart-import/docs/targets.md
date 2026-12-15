# Targets, Source Repos & Filtering

## Flow

Datasets are first cloned/exported then transformed and loaded. Individual datasets can be cloned:

```bash
uv run snakemake --cores=4 clone_all --quiet | npx pjl
```

Or entire themes can be imported (e.g. cloning both NZ and Chatham Islands airports):

```shell
uv run snakemake --cores=4 theme_airport --quiet | npx pjl
```

## Targets

Each stage has a named rule, so you can stop at (or resume from) any point. Later targets pull in everything they need, so `all` on its own builds the lot.

| Target                                      | Builds                                        | What it does                                                                                                                        |
| ------------------------------------------- | --------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------- |
| `clone_<dataset>` / `clone_all`             | `data/source/<source>/.cloned_<YYYY-MM-DD>`   | clone or daily-fetch the source repos (once per source repo per day; see [Source repos](#source-repos))                             |
| `extract_<repo>` / `extract_all`            | `data/export/.sentinel/<entry>.exported`      | stage 1: clone + export per-commit parquets for `<repo>` / everything (when `KART_EXPORT_URL` is set, only missing/changed entries) |
| `schema_check_<theme>` / `schema_check_all` | `data/working/schema_check/<theme>.checked`   | check the theme's mapping against its schema on its own, without building anything (see [Config schema check](schema-check.md))     |
| `theme_<theme>`                             | `data/working/theme/release_<n>/<theme>.fgb`  | export, transform and merge the theme's datasets, for every configured release                                                      |
| `kart_theme_<theme>` / `kart_theme_all`     | `data/output/<theme>.bundle`                  | replay the theme's releases into a Kart repo, one commit per release, and pack it as a git bundle                                   |
| `kart_import_<repo>`                        | `data/output/<repo>/.imported`                | combine the bundles of every theme whose `target_repo` is `<repo>` into one git history                                             |
| `process_<repo>` / `process_all`            | `data/output/<repo>/.imported` / every repo's | stage 2: same target as `kart_import_<repo>` / `all`, named for the two-stage split                                                 |
| `bundle_<repo>` / `bundle_all`              | `data/bundle/<repo>.bundle`                   | pack the built repo into one git bundle file, to download and `kart clone <repo>.bundle <repo>`                                     |
| `push_<repo>` / `push_all`                  | `data/output/<repo>/.pushed`                  | push the built repo to its GitHub remote (see [Push](push.md))                                                                      |
| `all` (default)                             | every repo's `.imported`                      | the full pipeline for all configured repos                                                                                          |

Rule names come from the config, so `<theme>` is a file in `config/themes/` and `<repo>` is a key of `config/repos.yml` **with hyphens replaced by underscores** — snakemake rule names cannot contain `-`. Repo `topographic-data` therefore gives `kart_import_topographic_data`:

```shell
uv run snakemake --cores=4 kart_import_topographic_data --quiet | npx pjl
```

`uv run snakemake --list` prints every rule the current config generates.

Two flags worth knowing when re-running:

- `--rerun-incomplete` retries jobs snakemake marked incomplete after an interrupted run.
- `--forceall` rebuilds the **entire** DAG behind the target, which includes re-cloning every source dataset. To redo only the import stage, delete the sentinels you want rebuilt (`data/output/<repo>/.imported`, `data/output/<theme>.bundle`) and re-run without it.

## Source repos

Each source repo is cloned once under `data/source/<source>/`, and every dataset and lookup sourced from it reads that clone. A single-dataset Koordinates repo is named after its dataset (`data/source/nz_airport_polygons`); a multi-dataset repo, one whose entries set `source.dataset`, is named after the repo and shared, so every dataset pulling from `topographic-source-data` uses `data/source/topographic-source-data`.

To keep clones somewhere other than `data/source/` under this package — e.g. on a separate disk, shared and persistent across worktrees — override it with `KART_SOURCE_DIR` (it doesn't need to already exist; `clone_repo` creates it):

```shell
export KART_SOURCE_DIR=~/data/kart-source
```

Per-commit exports live the same way, one directory per source repo, but always under `data/export/` (not under `SOURCE_DIR`, and not configurable) — e.g. `data/export/nz_airport_polygons/nz_airport_polygons_<sha>.parquet`, or `data/export/topographic-source-data/<dataset-or-lookup-name>_<sha>.parquet` for entries sharing a multi-dataset repo. Every reader (`transform`, `prepare_lookup`, `fid_lifecycle`, `fetch_export`) gets there through `export_paths.export_entry_dir`/`entry_export_filename`, never a hardcoded path, so a dataset/lookup's own filename prefix is what keeps it from colliding with siblings in the same directory. `data/export/` is exactly what the two-stage split's S3 handoff syncs — kept separate from `SOURCE_DIR` so that sync never has to touch (or exclude) a real clone's `.kart`/`.git` contents, and separate from `data/working/` so the per-release symlink view there (`data/working/export/release_<n>/<dataset>.parquet`) stays purely local/derived, rebuildable from a dataset's release map without re-syncing anything.

## Limiting the work

For local runs, the pipeline can be narrowed by env var rather than by target. These are read at config-load time, so they shrink the DAG itself (which themes and releases exist as far as snakemake is concerned):

```shell
# only load these themes (comma separated, matches config/themes/<name>.yml)
export KART_IMPORT_THEME=airport,water_point
# only process these releases (comma separated release ids)
export KART_IMPORT_RELEASE=66,65,64
# human-readable transform intermediates; slower and larger than the parquet default
export KART_TRANSFORM_FORMAT=geojson
# human-readable theme merges; carries no column types, so kart guesses them (use for dev only)
export KART_THEME_FORMAT=geojson
```

Because they change which files the rules expect, keep them exported for every command in a given run. Flipping one mid-run invalidates the targets built before it.
