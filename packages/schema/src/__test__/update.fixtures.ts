/**
 * Refresh real-world schema test fixtures by re-extracting the existing feature `id`s
 * from each theme's `latest/` GeoParquet file (via DuckDB `httpfs` + `spatial`).
 *
 * Usage:
 *   npm run -w packages/schema update-fixtures
 *   npm run -w packages/schema update-fixtures -- --base https://d1jzh93b1t1cv.cloudfront.net/data/
 */
import { execFile, execFileSync } from 'node:child_process';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { parseArgs, promisify } from 'node:util';

import pLimit from 'p-limit';

const execFileAsync = promisify(execFile);
const Concurrency = 5;

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const FixturesPath = path.join(__dirname, 'fixtures');
const SourceDataUrl = 'https://d1jzh93b1t1cv.cloudfront.net/data/';

interface StacCollection {
  assets?: Record<string, { href: string }>;
}

interface GeoJsonFeature {
  type: 'Feature';
  id?: string;
  geometry: unknown;
  bbox?: [number, number, number, number];
  properties: Record<string, unknown>;
}

interface GeoJsonFeatureCollection {
  type: 'FeatureCollection';
  features: GeoJsonFeature[];
}

function rowToFeature(row: Record<string, unknown>): GeoJsonFeature {
  const { geometry, bbox, ...properties } = row;
  const feature: GeoJsonFeature = { type: 'Feature', id: String(properties['id']), geometry, properties };
  if (bbox != null && typeof bbox === 'object') {
    const b = bbox as Record<string, number>;
    if (b['xmin'] != null && b['ymin'] != null && b['xmax'] != null && b['ymax'] != null) {
      feature.bbox = [b['xmin'], b['ymin'], b['xmax'], b['ymax']];
    }
  }
  return feature;
}

function sqlQuote(value: string): string {
  return `'${value.replaceAll("'", "''")}'`;
}

async function resolveParquetUrl(base: string, theme: string): Promise<string> {
  const normalizedBase = base.endsWith('/') ? base : `${base}/`;
  const collectionUrl = new URL(`${theme}/latest/collection.json`, normalizedBase);
  const res = await fetch(collectionUrl);
  if (!res.ok) {
    throw new Error(`Failed to fetch ${collectionUrl.href}: HTTP ${res.status}`);
  }
  const collection = (await res.json()) as StacCollection;
  const parquetHref = collection.assets?.['parquet']?.href ?? `./${theme}.parquet`;
  return new URL(parquetHref, collectionUrl).href;
}

async function queryFeaturesById(parquetUrl: string, ids: string[]): Promise<Record<string, unknown>[]> {
  const idList = ids.map(sqlQuote).join(', ');
  const sql = `
SET enable_progress_bar = false;
LOAD httpfs;
LOAD spatial;
SELECT coalesce(to_json(list(t)), '[]') FROM (
  SELECT * REPLACE (
    ST_AsGeoJSON(
      CASE ST_GeometryType(geometry)
        WHEN 'POLYGON' THEN ST_Envelope(geometry)
        WHEN 'MULTIPOLYGON' THEN ST_Multi(ST_Envelope(geometry))
        ELSE ST_SimplifyPreserveTopology(geometry, 1e9)
      END
    ) AS geometry
  )
  FROM read_parquet(${sqlQuote(parquetUrl)})
  WHERE id IN (${idList})
) t;
`;

  const { stdout } = await execFileAsync('duckdb', ['-dark-mode', '-noheader', '-list', '-c', sql], {
    encoding: 'utf8',
    maxBuffer: 64 * 1024 * 1024,
  });
  if (!stdout.trim()) return [];

  const rows = JSON.parse(stdout) as Array<Record<string, unknown>>;
  const byId = new Map<string, Record<string, unknown>>();
  for (const row of rows) {
    if (typeof row['geometry'] === 'string') row['geometry'] = JSON.parse(row['geometry']);
    byId.set(String(row['id']), row);
  }

  return ids.map((id) => byId.get(id)).filter((r): r is Record<string, unknown> => r != null);
}

const roundNumbers = (_key: string, value: unknown): unknown =>
  typeof value === 'number' && !Number.isInteger(value) ? Number(value.toFixed(6)) : value;

async function main(): Promise<void> {
  const { values } = parseArgs({ options: { base: { type: 'string', default: SourceDataUrl } } });

  const themes = fs
    .globSync('*.geojson', { cwd: FixturesPath })
    .map((f) => path.basename(f, '.geojson'))
    .sort();

  const limit = pLimit(Concurrency);
  let totalUpdated = 0;
  let totalMissing = 0;

  await Promise.all(
    themes.map((theme) =>
      limit(async () => {
        const fixturePath = path.join(FixturesPath, `${theme}.geojson`);
        const existing = JSON.parse(fs.readFileSync(fixturePath, 'utf8')) as GeoJsonFeatureCollection;
        const ids = existing.features
          .map((f) => f.id ?? (typeof f.properties['id'] === 'string' ? f.properties['id'] : ''))
          .filter(Boolean);
        if (ids.length === 0) return;

        const parquetUrl = await resolveParquetUrl(values.base, theme);
        const updated = await queryFeaturesById(parquetUrl, ids);
        const foundIds = new Set(updated.map((r) => String(r['id'])));
        const missingIds = ids.filter((id) => !foundIds.has(id));

        const fc: GeoJsonFeatureCollection = { type: 'FeatureCollection', features: updated.map(rowToFeature) };
        fs.writeFileSync(fixturePath, JSON.stringify(fc, roundNumbers));
        totalUpdated += updated.length;
        totalMissing += missingIds.length;

        const missingNote = missingIds.length > 0 ? ` (WARNING: ${missingIds.length} id(s) missing in latest)` : '';
        console.log(`  ${theme.padEnd(24)} ${updated.length}/${ids.length} updated${missingNote}`);
      }),
    ),
  );

  execFileSync('npx', ['oxfmt', FixturesPath], { stdio: 'inherit' });

  console.log(`\nDone: ${totalUpdated} features updated across ${themes.length} theme(s), ${totalMissing} missing.`);

  if (totalMissing > 0) process.exit(1);
}

await main();
