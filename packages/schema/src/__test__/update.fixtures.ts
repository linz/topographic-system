/**
 * Refresh real-world schema test fixtures by re-extracting the existing feature `id`s
 * from each theme's `latest/` GeoParquet file (via DuckDB `httpfs` + `spatial`).
 *
 * Usage:
 *   npm run -w packages/schema update-fixtures
 *   npm run -w packages/schema update-fixtures -- --base https://d1jzh93b1t1cv.cloudfront.net/data/
 */
import { execFileSync } from 'node:child_process';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { parseArgs } from 'node:util';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const FixturesPath = path.join(__dirname, 'fixtures');
const SourceDataUrl = 'https://d1jzh93b1t1cv.cloudfront.net/data/';

interface StacCollection {
  assets?: Record<string, { href: string }>;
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

function queryFeaturesById(parquetUrl: string, ids: string[]): Record<string, unknown>[] {
  const idList = ids.map(sqlQuote).join(', ');
  const sql = `
SET enable_progress_bar = false;
LOAD httpfs;
LOAD spatial;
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
WHERE id IN (${idList});
`;

  const out = execFileSync('duckdb', ['-dark-mode', '-json', '-c', sql], {
    encoding: 'utf8',
    maxBuffer: 64 * 1024 * 1024,
  });
  if (!out.trim()) return [];

  const rows = JSON.parse(out) as Array<Record<string, unknown>>;
  const byId = new Map<string, Record<string, unknown>>();
  for (const row of rows) {
    if (typeof row['geometry'] === 'string') row['geometry'] = JSON.parse(row['geometry']);
    byId.set(String(row['id']), row);
  }

  return ids.map((id) => byId.get(id)).filter((r): r is Record<string, unknown> => r != null);
}

async function main(): Promise<void> {
  const { values } = parseArgs({ options: { base: { type: 'string', default: SourceDataUrl } } });

  const themes = fs
    .globSync('*.json', { cwd: FixturesPath })
    .map((f) => path.basename(f, '.json'))
    .sort();

  let totalUpdated = 0;
  let totalMissing = 0;

  for (const theme of themes) {
    const fixturePath = path.join(FixturesPath, `${theme}.json`);
    const existing = JSON.parse(fs.readFileSync(fixturePath, 'utf8')) as Array<{ id: string }>;
    const ids = existing.map((r) => r.id).filter(Boolean);
    if (ids.length === 0) continue;

    const parquetUrl = await resolveParquetUrl(values.base, theme);
    const updated = queryFeaturesById(parquetUrl, ids);
    const foundIds = new Set(updated.map((r) => String(r['id'])));
    const missingIds = ids.filter((id) => !foundIds.has(id));

    fs.writeFileSync(fixturePath, JSON.stringify(updated));
    totalUpdated += updated.length;
    totalMissing += missingIds.length;

    const missingNote = missingIds.length > 0 ? ` (WARNING: ${missingIds.length} id(s) missing in latest)` : '';
    console.log(`  ${theme.padEnd(24)} ${updated.length}/${ids.length} updated${missingNote}`);
  }

  execFileSync('npx', ['oxfmt', FixturesPath], { stdio: 'inherit' });

  console.log(`\nDone: ${totalUpdated} features updated across ${themes.length} theme(s), ${totalMissing} missing.`);

  if (totalMissing > 0) process.exit(1);
}

await main();
