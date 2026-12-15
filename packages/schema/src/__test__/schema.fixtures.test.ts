import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { describe, it } from 'node:test';
import { fileURLToPath } from 'node:url';

import addFormats from 'ajv-formats';
import Ajv2020 from 'ajv/dist/2020.js';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const FIXTURES_DIR = path.join(__dirname, 'fixtures');
const SCHEMA_DIR = path.resolve(__dirname, '../../../../schema/v0.3');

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

function featureToRow(feature: GeoJsonFeature): Record<string, unknown> {
  const row: Record<string, unknown> = { ...feature.properties, geometry: feature.geometry };
  if (feature.bbox && feature.bbox.length === 4) {
    row['bbox'] = { xmin: feature.bbox[0], ymin: feature.bbox[1], xmax: feature.bbox[2], ymax: feature.bbox[3] };
  }
  return row;
}

const fixtureFiles = fs
  .readdirSync(FIXTURES_DIR)
  .filter((f) => f.endsWith('.geojson'))
  .sort();

describe('real-world feature permutations match v0.3 JSON schemas', () => {
  assert.ok(fixtureFiles.length > 0, 'Expected fixture files in fixtures/');

  for (const file of fixtureFiles) {
    const theme = file.replace(/\.geojson$/, '');
    it(`should validate ${theme}`, () => {
      const schemaPath = path.join(SCHEMA_DIR, `${theme}.json`);
      assert.ok(fs.existsSync(schemaPath), `Missing schema ${schemaPath} (run: npm run -w packages/schema bundle)`);

      const schema = JSON.parse(fs.readFileSync(schemaPath, 'utf8'));
      const ajv = new Ajv2020.default({ strict: true, allErrors: true, discriminator: true });
      addFormats.default(ajv);
      const validate = ajv.compile(schema);

      const fc = JSON.parse(fs.readFileSync(path.join(FIXTURES_DIR, file), 'utf8')) as GeoJsonFeatureCollection;
      const rows = fc.features.map(featureToRow);
      assert.ok(rows.length > 0, `${file} should contain at least 1 sample feature`);

      const failures: string[] = [];
      for (const row of rows) {
        if (!validate(row)) {
          const errs = (validate.errors ?? []).map((e) => `${e.instancePath || '/'}: ${e.message}`).join('; ');
          failures.push(
            `t50_fid=${String(row['t50_fid'])} type=${String(row['type'])} subtype=${String(row['subtype'])}: ${errs}`,
          );
        }
      }

      assert.deepStrictEqual(failures, [], `${theme} failed validation on ${failures.length}/${rows.length} samples`);
    });
  }
});
