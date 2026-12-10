/**
 * Refresh real-world schema test fixtures by re-extracting the existing feature `id`s
 * from each theme's `latest/` GeoParquet file (via DuckDB `httpfs` + `spatial`).
 *
 * Usage:
 *   npm run -w packages/schema update-fixtures
 *   npm run -w packages/schema update-fixtures -- --themes land_cover_point,structure_point
 *   npm run -w packages/schema update-fixtures -- --base https://d1jzh93b1t1cv.cloudfront.net/data/
 */
import { execFileSync } from 'node:child_process';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { parseArgs } from 'node:util';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const FIXTURES_DIR = path.join(__dirname, 'fixtures');
const DEFAULT_BASE = 'https://d1jzh93b1t1cv.cloudfront.net/data/';

interface StacCollection {
  assets?: Record<string, { href: string }>;
}

function sqlQuote(value: string): string {
  return `'${value.replaceAll("'", "''")}'`;
}

async function resolveParquetUrl(base: string, theme: string): Promise<string> {
  const normalizedBase = base.endsWith('/') ? base : `${base}/`;
  const isRemote = normalizedBase.startsWith('http://') || normalizedBase.startsWith('https://');

  if (isRemote) {
    const collectionUrl = new URL(`${theme}/latest/collection.json`, normalizedBase);
    const res = await fetch(collectionUrl);
    if (!res.ok) {
      throw new Error(`Failed to fetch ${collectionUrl.href}: HTTP ${res.status}`);
    }
    const collection = (await res.json()) as StacCollection;
    const parquetHref = collection.assets?.['parquet']?.href ?? `./${theme}.parquet`;
    return new URL(parquetHref, collectionUrl).href;
  }

  const localBase = normalizedBase.startsWith('file://') ? fileURLToPath(normalizedBase) : normalizedBase;
  const collectionPath = path.join(localBase, theme, 'latest', 'collection.json');
  if (fs.existsSync(collectionPath)) {
    const collection = JSON.parse(fs.readFileSync(collectionPath, 'utf8')) as StacCollection;
    const parquetHref = collection.assets?.['parquet']?.href ?? `./${theme}.parquet`;
    return path.resolve(path.dirname(collectionPath), parquetHref);
  }
  const directLatest = path.join(localBase, theme, 'latest', `${theme}.parquet`);
  if (fs.existsSync(directLatest)) return directLatest;
  return path.join(localBase, `${theme}.parquet`);
}

function queryFeaturesById(parquetLocation: string, ids: string[]): Record<string, unknown>[] {
  const isRemote = parquetLocation.startsWith('http://') || parquetLocation.startsWith('https://');
  const idList = ids.map(sqlQuote).join(', ');

  // Inspect schema first so we handle both GeoParquet GEOMETRY and WKB BLOB, and exclude optional bbox/release cols.
  const descOut = execFileSync(
    'duckdb',
    [
      '-dark-mode',
      '-json',
      '-c',
      `SET enable_progress_bar = false; ${isRemote ? 'LOAD httpfs;' : ''} LOAD spatial; DESCRIBE SELECT * FROM read_parquet(${sqlQuote(parquetLocation)});`,
    ],
    { encoding: 'utf8', maxBuffer: 64 * 1024 * 1024 },
  );
  const cols = JSON.parse(descOut) as Array<{ column_name: string; column_type: string }>;
  const geomCol = cols.find((c) => c.column_name === 'geometry');
  const geomExpr =
    geomCol?.column_type === 'BLOB'
      ? 'ST_AsGeoJSON(ST_Centroid(ST_GeomFromWKB(geometry)))'
      : 'ST_AsGeoJSON(ST_Centroid(geometry))';

  const skipCols = new Set(['geometry', 'bbox', 'release_from', 'release_to']);
  const dataCols = cols.map((c) => c.column_name).filter((c) => !skipCols.has(c));
  const hasReleaseTo = cols.some((c) => c.column_name === 'release_to');

  const sql = `
SET enable_progress_bar = false;
${isRemote ? 'LOAD httpfs;' : ''}
LOAD spatial;
${
  hasReleaseTo
    ? `WITH ranked AS (
  SELECT ${dataCols.join(', ')}, ${geomExpr} AS _geom_json,
         row_number() OVER (PARTITION BY id ORDER BY release_to DESC) AS _rn
  FROM read_parquet(${sqlQuote(parquetLocation)})
  WHERE id IN (${idList})
)
SELECT ${dataCols.join(', ')}, _geom_json FROM ranked WHERE _rn = 1;`
    : `SELECT ${dataCols.join(', ')}, ${geomExpr} AS _geom_json
FROM read_parquet(${sqlQuote(parquetLocation)})
WHERE id IN (${idList});`
}
`;

  const out = execFileSync('duckdb', ['-dark-mode', '-json', '-c', sql], {
    encoding: 'utf8',
    maxBuffer: 64 * 1024 * 1024,
  });
  if (!out.trim()) return [];

  const rows = JSON.parse(out) as Array<Record<string, unknown>>;
  const byId = new Map<string, Record<string, unknown>>();
  for (const row of rows) {
    const rawGeom = row['_geom_json'];
    delete row['_geom_json'];
    row['geometry'] =
      typeof rawGeom === 'string' ? JSON.parse(rawGeom) : (rawGeom ?? { type: 'Point', coordinates: [174.0, -41.0] });
    byId.set(String(row['id']), row);
  }

  // Preserve original fixture ordering
  const ordered: Record<string, unknown>[] = [];
  for (const id of ids) {
    const found = byId.get(id);
    if (found) ordered.push(found);
  }
  return ordered;
}

async function main(): Promise<void> {
  const { values } = parseArgs({
    options: { base: { type: 'string', default: DEFAULT_BASE }, themes: { type: 'string', default: '' } },
  });

  const requested = values.themes
    ? values.themes
        .split(',')
        .map((s) => s.trim())
        .filter(Boolean)
    : fs
        .readdirSync(FIXTURES_DIR)
        .filter((f) => f.endsWith('.json'))
        .map((f) => f.replace(/\.json$/, ''))
        .sort();

  let totalUpdated = 0;
  let totalMissing = 0;

  for (const theme of requested) {
    const fixturePath = path.join(FIXTURES_DIR, `${theme}.json`);
    if (!fs.existsSync(fixturePath)) {
      console.warn(`Skipping ${theme}: no existing fixture at ${fixturePath}`);
      continue;
    }

    const existing = JSON.parse(fs.readFileSync(fixturePath, 'utf8')) as Array<{ id: string }>;
    const ids = existing.map((r) => r.id).filter(Boolean);
    if (ids.length === 0) continue;

    const parquetUrl = await resolveParquetUrl(values.base, theme);
    const updated = queryFeaturesById(parquetUrl, ids);
    const foundIds = new Set(updated.map((r) => String(r['id'])));
    const missingIds = ids.filter((id) => !foundIds.has(id));

    fs.writeFileSync(fixturePath, JSON.stringify(updated, null, 2) + '\n');
    totalUpdated += updated.length;
    totalMissing += missingIds.length;

    const missingNote = missingIds.length > 0 ? ` (WARNING: ${missingIds.length} id(s) missing in latest)` : '';
    console.log(`  ${theme.padEnd(24)} ${updated.length}/${ids.length} updated${missingNote}`);
  }

  console.log(`\nDone: ${totalUpdated} features updated across ${requested.length} theme(s), ${totalMissing} missing.`);
}

await main();
