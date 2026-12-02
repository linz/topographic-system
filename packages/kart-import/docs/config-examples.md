# Example YAML Configuration Files

## Theme config

```yaml
name: road_line
target_repo: topographic-data
target_epsg: EPSG:4167

datasets:
  - source: kart@data.koordinates.com:linz/nz-road-centrelines-topo-150k
    name: road_line
    mapping:
      id: $t50_fid # target column `id` is based on source column `t50_fid`
      feature_type: road # target column `feature_type` gets populated with literal value `road` for all rows
      status: $ # plain `$` resolves to the source column of the same name (i.e. `status` in this case)
      name: { source: $, default: 'unnamed road' } # use source value if present, default value if null
      highway_number: # same as above but with a different notation style
        source: $hway_num
        default: 888
      way_count: $
      road_access: $
      # `fixup: true`: this column is modified by a dataset fixup (listed under `fixups:` below),
      # so the static schema check skips it.
      # Use for a placeholder the fixup fills, or a transient input column it consumes and drops:
      origin_x: { fixup: true }
      example_name: { source: $source_name, fixup: true }
      # `since_release`: this source column first appears in this release. Used when a source
      # schema gained a column part way through its history. Earlier releases emit NULL instead
      # of failing; from this release on an absent column is an error
      # A column that *is* present is always mapped whatever the release,
      # so a boundary set too late loses no data.
      orientation: { source: $orientatn, since_release: 49 }
    # NOTE: Fictional examples for illustrative purposes :-)
    corrections: # declarative value corrections, applied after `mapping` (operate on target column names).
      # keys are matched on their raw YAML value, so the key's type must match the column's:
      # use an int key (`1`) for an int column and a quoted string (`'1'`) for a string column.
      # a type mismatch (e.g. string key vs int column) raises rather than silently matching nothing.
      # `replace`: remap values within a single column (multiple old -> new pairs allowed)
      - { column: way_count, replace: { 1: 'one way' } }
      - { column: road_access, replace: { m: mp } }
      # `set` + `where`: set a column on the rows where every `where` condition matches.
      # entries apply in order, so later ones see the results of earlier ones.
      - { column: road_access, set: private, where: { status: closed } }
    fixups: # release-aware Python repairs registered in `kart_import.fixups.FIXUPS`
      - fn: map_sheet_origin
        releases: [64, 65] # omit `releases` to apply the fixup to every release
    # `backfill`: releases predating the source's first commit reuse its earliest export instead of
    # an empty layer, and each release is transformed on its own so fixups can rewind it
    # (e.g. `map_sheet_published` picks the edition published by the release's date)
    backfill: true
```

## Left Join Example

```yaml
name: road_line_with_lookup
target_repo: topographic-data-demo
target_epsg: EPSG:4167

lookups:
  - name: road_width_lkp
    source:
      url: git@github.com:linz/topographic-source-data
      dataset: linz_road_cl # lookup dataset name in the repository
    key: t50_fid # key column in the *lookup* dataset
    columns:
      - width # source column(s) to bring in from the lookup

datasets:
  - source: kart@data.koordinates.com:linz/nz-road-centrelines-topo-150k
    name: road_line_with_lookup
    mapping:
      id: $t50_fid # target column `id` is based on source column `t50_fid`
      feature_type: road # target column `feature_type` gets populated with literal value `road` for all rows
      status: $ # plain `$` resolves to the source column of the same name (i.e. `status` in this case)
      name: { source: $, default: 'unnamed road' } # use source value if present, default value if null
      highway_number: # same as above but with a different notation style
        source: $hway_num
        default: 888
      width_indicator: $road_width_lkp.width # populated from the lookup defined at the top of the file, using the `width` column from that lookup
      width_indicator2:
        source: $road_width_lkp.width
        default: 'wide' # lookups also support defaults if the key value is not found in the lookup dataset
    joins:
      - lookup: road_width_lkp
        left_on: t50_fid # key column in the *source* dataset to join on
```

## Theme Lookup Example

A lookup can read another theme that this run builds, instead of cloning a source repo. Use it to link to a feature in one of our own target repos (such as `topographic-data`) without cloning that repo, so no target repo depends on another. A test fails if a theme clones a target repo.

```yaml
lookups:
  - name: road_line
    theme: road_line # instead of `source`
    columns: [id, highway_number]
    geometry: true
```

- The `road_line` theme is built first, even when `KART_IMPORT_THEME` names only this theme. It is built but not imported.
- Each release joins against that release's build of the theme.
- A theme lookup can read `id`, `created_at`, `updated_at`, and any column that every one of the theme's datasets maps. Other columns fail when the config loads.

