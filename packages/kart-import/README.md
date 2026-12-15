# Import nztopo50 history

Snakemake-based pipeline for importing topographic data from LINZ Data Service (via Kart), transforming it into themed datasets, and importing it back into Kart.

All commands below are run from `packages/kart-import/`.

## Prerequisites

- **`uv`** with Python 3.12 or 3.13 (see `requires-python` in `pyproject.toml`).
- **`kart` v0.17.1+** and **`git`** on `PATH`.
- **Generated JSON schemas** in `schema/` at the repo root (built from `packages/schema`):

  ```shell
  npm ci && npm run -w packages/schema bundle
  ```

- **LDS SSH key** (Stage 1 / `extract_*` only): register your public key in your [LINZ Data Service](https://data.linz.govt.nz/) profile settings and verify with `ssh -T kart@data.koordinates.com`.
- **`pjl`** (optional): pretty-prints the pipeline's JSON logs (`| npx pjl`).

## Basic commands

The pipeline splits into two stages so cloning/exporting from LDS (needs SSH) and downstream processing (no SSH needed) can run independently.

`<repo>` is a key in `config/repos.yml` with hyphens replaced by underscores (e.g. `topographic_data`, `topographic_contour_data`, `topographic_product_data`).

### 1. Extract (`extract_<repo>` / `extract_all`)

By default, `extract_*` checks each entry's remote git HEAD against `KART_EXPORT_URL` (defaulting to `https://d1jzh93b1t1cv.cloudfront.net/source/export/`) and **only clones/extracts entries that are missing, config-mismatched, or have a newer upstream commit** into `data/export/`:

```shell
# Extract a single target repo's missing/changed datasets
uv run snakemake --cores=4 extract_topographic_data --quiet | npx pjl
uv run snakemake --cores=4 extract_topographic_product_data --quiet | npx pjl
uv run snakemake --cores=4 extract_topographic_contour_data --quiet | npx pjl

# Extract all missing/changed datasets
uv run snakemake --cores=4 extract_all --quiet | npx pjl

# Force a full local extract without checking remote exports
KART_EXPORT_URL=local uv run snakemake --cores=4 extract_topographic_data --quiet | npx pjl
```

### 2. Process (`process_<repo>` / `process_all`)

Run lifecycle, transform, theme merge, and Kart import into `data/output/<repo>` (**no LDS SSH access needed** — fetches needed exports lazily from `KART_EXPORT_URL` by default):

```shell
# Process a single target repo (fetches needed exports from CloudFront by default)
uv run snakemake --cores=4 process_topographic_data --quiet | npx pjl
uv run snakemake --cores=4 process_all --quiet | npx pjl

# Or override with S3 / local exports:
KART_EXPORT_URL=s3://linz-topography-nonprod/source/export/ \
  uv run snakemake --cores=4 process_all --quiet | npx pjl
KART_EXPORT_URL=local uv run snakemake --cores=4 process_topographic_data --quiet | npx pjl
```

### Common environment variables

```shell
export KART_EXPORT_URL=https://d1jzh93b1t1cv.cloudfront.net/source/export/  # default; set to `local` or "" to disable
export KART_IMPORT_THEME=airport,water_point   # narrow to specific themes
export KART_IMPORT_RELEASE=66,65,64            # narrow to specific releases
export KART_IMPORT_THREAD_COUNT=4              # worker threads per job (default 4)
export KART_SOURCE_DIR=~/data/kart-source      # override local clone directory
```

## Detailed documentation

| Guide                                       | Covers                                                                                                                       |
| ------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------- |
| [Targets & source repos](docs/targets.md)   | All Snakemake targets (`clone_*`, `theme_*`, `kart_theme_*`, `bundle_*`), source repo layout, limiting work, and rerun flags |
| [Transform pipeline](docs/transform.md)     | Release→commit resolution, feature identity (`lifecycle`), order of operations, column types, and timestamps                 |
| [Push](docs/push.md)                        | Pushing built repos to GitHub (`push_<repo>`, `KART_PUSH_MASTER`, `KART_PUSH_FORCE`, `config/repos.yml`)                     |
| [Config schema check](docs/schema-check.md) | Static mapping checks against `schema/<theme>.json`, `schema_version`, and `KART_SCHEMA_CHECK`                               |
| [Config examples](docs/config-examples.md)  | Example theme YAML configs, corrections, fixups, left joins, and theme lookups                                               |
