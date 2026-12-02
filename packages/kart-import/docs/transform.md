# Transform Pipeline

The stages between `clone` and `kart_theme` (`export`, `prepare_lookup`, `transform`, `theme_release`) are wildcard rules driven by the theme config, so they have no named targets — `theme_<theme>` pulls them all in. To run one on its own, ask for its output file, or invoke the module directly to bypass snakemake:

```shell
uv run snakemake --cores=4 data/working/transform/release_66/nz_airport_polygons.parquet --quiet | npx pjl
uv run python -m kart_import.assets.transform nz_airport_polygons 66
uv run python -m kart_import.assets.transform nz_airport_polygons
```

## Releases resolve to commits

`config/topo50_release.yml` maps each release id to a cutoff timestamp. Every stage resolves a release to the last source commit at or before that cutoff, taken from the remote-tracking tip rather than local `HEAD`. Releases whose cutoff predates a source's history resolve to nothing and are skipped for that dataset.

Consecutive releases frequently resolve to the same commit, so the work is deduplicated: `export` runs `kart export` once per commit and symlinks it into each `release_<n>/` directory, and `transform` writes one output for the earliest release with the same fingerprint (resolved source export + the commit each join's lookup resolves to) and symlinks the rest to it. This is why a fixup gated to a non-canonical release is rejected with an error naming the release to gate to instead: that release is never transformed in its own right.

## Feature identity

`lifecycle` walks the exported per-commit parquets in release order, diffs each commit against the previous, and records when each feature first appeared and last changed into `data/working/lifecycle/<dataset>_release<first>-<last>.json`. The key is `t50_fid` if the source schema carries one, otherwise Kart's `auto_pk`.

From that first-seen commit, `transform` derives the feature's `id` (a reproducible UUIDv7 seeded with the commit timestamp and the fid), plus `created_at` and `updated_at`. IDs are therefore stable across re-runs, but only for a given release span: the filename encodes the span, and narrowing it with `KART_IMPORT_RELEASE` makes some features first appear later than they really did, changing their IDs. _Run the full range for anything you intend to push._

## Order of operations

Per dataset, per release, `transform` applies:

1. **joins**: left-join each configured lookup's selected columns, namespaced as `<lookup>.<column>`. Unmatched keys, and releases predating the lookup's own history, give nulls; a key-type mismatch raises before the frame is touched.
2. **lifecycle**: attach `id`, `created_at` and `updated_at`. A feature absent from the lifecycle file is an error.
3. **projection**: reproject to the theme's `target_epsg` and snap coordinates to `1e-8` degrees (~1mm) to keep floating-point noise out of the diffs.
4. **mapping**: build the target columns from `mapping`. `$` / `$col` reference a source column, anything else is a literal; `default` fills nulls; a missing source column raises unless `since_release` excuses it for this release.
5. **corrections**: declarative `replace` and `set`/`where`, in config order, against the **target** column names from step 4. Matching is type-strict.
6. **fixups**: Python repairs from `kart_import.fixups.FIXUPS`, in config order, optionally gated to specific releases.

The result is `data/working/transform/release_<n>/<dataset>.parquet` (`.json` under `KART_TRANSFORM_FORMAT=geojson`). `theme_release` then concatenates the theme's datasets for that release, reconciles the column types (below), sorts by `id` for a stable row order, and writes `data/working/theme/release_<n>/<theme>.fgb` (the file `kart_theme_<theme>` commits).

## Column types

Kart takes each column's type from the file it imports, so the merge has to hand it the type we intend rather than one that happens to survive a concatenation. Two things get in the way:

- A dataset mapped `col: null` contributes a column that is NULL for every row. Concatenated with a sibling's integer column, pandas widens the result to `object`, and pyogrio writes an `object` column as `OFTString`. An integer would reach kart as text.
- FlatGeobuf declares each column's type; GeoJSON does not, leaving kart to auto-detect from the JSON text. Hence the `.fgb` default, and why `KART_THEME_FORMAT=geojson` is dev only. Do not import a repo built that way into production.

So `theme_release` reconciles types in two passes around the concatenation:

1. **unify** (before): give every frame one dtype per column, taken from the datasets that actually carry values and pushed onto the ones that don't, always as a nullable dtype (`Int32`, not `int32`) so a NULL cannot degrade it. Consults no schema files. Where sources genuinely disagree (e.g. text in one, integer in another) it declines to invent a common type and leaves the column to the next pass.
2. **coerce** (after): force the dtypes `schema/<theme>.json` declares. A source handing us a float where the schema says `integer` is converted here if it is exactly representable, and raises naming the theme and column if it is not, rather than silently becoming text downstream. Every column the schema describes is cast, including one whose dtype is merely _compatible_ with the target. Note: integer values are capped at `Int32` due to hyparquet / Ajv constraints. This will need fixing if `t50_fid` grows beyond `Int32`. Columns the schema does not describe, and themes with no schema at all, keep their unified dtype.

Which schema file the coerce pass reads is selected by a theme's own **`schema_version`**, the same selection used for the static check, so it decides output dtypes as well as config validation. See [Config schema check](schema-check.md).

A column the coerce pass could not type because no dataset in the release carried a value for it _and_ the schema had no dtype to settle it with, stays `object` and is written as text. That is logged as a warning naming the columns:

```
airport: no dtype for metadata, t50_fid; will be written as text
```

## Timestamps & lookups

`created_at` and `updated_at` are normalised to RFC 3339 UTC text (`2015-11-19T02:26:49Z`) during the coerce pass. They are handled by column name rather than left to the schema, so a theme without a schema emits the same text as one with.

The values are parsed and reformatted rather than passed through: `format: date-time` requires an offset, and `astype("string")` over a datetime column yields a space-separated form that fails it.

Lookups take a slightly different path: they are exported once per distinct commit (`export_lookup`), then `prepare_lookup` slims each export to the key plus the selected columns, dropping keyless rows and deduplicating on the key so a join cannot fan out rows. Lookups are never emitted as theme features. See [Left Join Example](config-examples.md#left-join-example).

A lookup can also read a theme that the same run builds, instead of cloning a repo. See [Theme Lookup Example](config-examples.md#theme-lookup-example).

