# Topographic System Schemas

TypeSpec definitions for LINZ Topographic datasets, compiled by [@linzjs/typespec-emitter](../typespec-emitter/README.md) into versioned JSON Schemas (`schema/<version>/`), Kart schemas, and TypeScript types (`src/types/<version>/`).

## Structure

```text
src/
├── main.tsp          # Entrypoint importing features/ and nztopo50/
├── features/         # Topographic feature themes (multi-type themes split into <theme>/<type>.tsp)
├── nztopo50/         # NZTopo50 product datasets
└── __test__/         # Real-world GeoJSON fixture validation tests
```

## Commands

```bash
# Compile TypeSpec to JSON Schema, Kart schemas, and TypeScript types (formats output)
npm run bundle

# Format TypeSpec files
npm run format

# Check TypeSpec formatting
npm run check

# Validate real-world GeoJSON fixtures against emitted v0.3 JSON Schemas
npm test

# Refresh GeoJSON fixtures from latest published GeoParquets
npm run update-fixtures
```
