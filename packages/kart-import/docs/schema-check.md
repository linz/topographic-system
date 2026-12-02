# Config Schema Check

Before any of a theme's datasets are processed, the `schema_check` rule statically checks the theme's `mapping` against `schema/<theme>.json` as a cheap, early guard for authoring mistakes. It runs once for each theme the target builds, so `bundle_topographic_data` only checks `topographic-data`'s themes (and any theme they depend on). To check themes without building them, run `schema_check_<theme>` or `schema_check_all`.

The checks are:

1. **unknown target column**: a mapping key that is not a schema property.
2. **bad literal constant**: a literal value that violates the property's `const`/`enum`/`type`.
3. **null into a non-nullable field**: `col: null` where the schema forbids null.
4. **missing required column**: a schema `required` property that is neither mapped nor supplied by the pipeline, so the output row would omit it.

It does not replace the GeoParquet data validation run in CI. Columns tagged `fixup: true` are skipped for the value checks (2/3) but still count as _present_ for the required check (4).

The same schemas are read a second time, at merge rather than load, to supply the dtypes [`theme_release` coerces to](transform.md#column-types): `integer` → `Int64`, `number` → `Float64`, `string` → `string`, `boolean` → `boolean`, all nullable. `anyOf: [{...}, {type: null}]` is read as the nullable form of its non-null branch, and `$ref` is resolved within the document. A property the mapping does not supply a scalar for (i.e. `geometry`, declared only as `not: {type: null}`; and `bbox`, declared as object) contributes no dtype, and neither does a theme with no schema file.

A missing schema file is reported for every version a theme's `schema_version` uses. In `warn` mode that allows a schema-less dev run, whose output keeps the dtypes the sources carried; in `strict` mode it raises, so a run that is meant to be checked can't silently go without schemas.

Some columns are populated by the pipeline rather than a mapping and so are always treated as present for the required check: `id`, `created_at`, `updated_at` (import), `geometry` (`kart export`), and `bbox` (`to-parquet`). Any other required column must be mapped explicitly.

## `schema_version`

Every theme declares its own `schema_version` in its yaml config; there is no global default, so this field is required. It's a release-keyed mapping with a mandatory `default` plus the release id each later version takes over from — a theme with only one version still needs a mapping, just with no overrides:

```yaml
schema_version:
  default: v0.3
  67: v0.4 # releases before 67 are checked/coerced against v0.3, 67 onward against v0.4
```

`kart_import_theme` records which version applies as the `linz_schema` kart meta item on the dataset. When the mapping's resolved version changes between consecutive imported releases, the meta update rides along in that release's own import commit (via `kart meta set --amend`) rather than a separate commit, with the commit message noting it:

```
feat(airport): import release 67

schema changed to v0.4
```

## Environment variables

```shell
# warn (default): log problems and continue | strict: raise | off: skip
export KART_SCHEMA_CHECK=strict          # e.g. in CI or a pre-commit hook, with `uv run snakemake --cores=4 schema_check_all`
export KART_SCHEMA_DIR=/path/to/schema   # override the schema root (folder must exist)
```

