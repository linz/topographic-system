# Topographic System Schemas

TypeSpec definitions for LINZ Topographic datasets, compiled by `@linzjs/typespec-emitter` into versioned JSON Schemas (`schema/<version>/`), Kart schemas, and TypeScript types (`src/types/<version>/`).

## Structure

```text
src/
├── main.tsp          # Entrypoint importing features/ and nztopo50/
├── common.tsp        # Versions enum, TopographicFeature, GeoParquet, shared enums
├── features/         # Topographic feature themes (multi-type themes split into <theme>/<type>.tsp)
├── nztopo50/         # NZTopo50 product datasets
└── __test__/         # Real-world GeoJSON fixture validation tests
```

## Versioning

Schemas use `@typespec/versioning` via `Versions` in `src/common.tsp` (e.g. `v0.3`, `v0.4`). Mark breaking changes with `@added`, `@removed`, or `@typeChangedFrom` rather than duplicating files.

## Commands

Run from the repository root:

```bash
# Compile TypeSpec to JSON Schema, Kart schemas, and TypeScript types (formats output)
npm run -w packages/schema bundle

# Format TypeSpec files
npm run -w packages/schema format

# Check TypeSpec formatting
npm run -w packages/schema check

# Validate real-world GeoJSON fixtures against emitted v0.3 JSON Schemas
npm test -w packages/schema

# Refresh GeoJSON fixtures from latest published GeoParquets
npm run -w packages/schema update-fixtures
```
