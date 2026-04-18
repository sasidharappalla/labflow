import { readFile } from 'node:fs/promises';
import { resolve } from 'node:path';

const API = process.env.API_URL ?? 'http://localhost:3000';

function log(msg: string, extra: unknown = '') {
  const stamp = new Date().toISOString();
  console.log(`[${stamp}] ${msg}`, typeof extra === 'string' ? extra : JSON.stringify(extra));
}

async function main(): Promise<void> {
  log('checking /ready');
  const ready = await fetch(`${API}/ready`);
  if (!ready.ok) throw new Error(`/ready returned ${ready.status}`);

  const samplePath = resolve(process.cwd(), 'scripts/sample-batch.json');
  const body = await readFile(samplePath, 'utf8');
  log('POST /api/v1/events/batch');
  const ingest = await fetch(`${API}/api/v1/events/batch`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body,
  });
  const ingestJson = await ingest.json();
  log(`ingest -> ${ingest.status}`, ingestJson);

  const experimentId = 'aaaaaaaa-0000-0000-0000-000000000001';
  log('waiting 4s for processor + notifier');
  await new Promise((r) => setTimeout(r, 4000));

  for (const path of [
    `/api/v1/experiments/${experimentId}`,
    `/api/v1/experiments/${experimentId}/summary`,
    `/api/v1/experiments/${experimentId}/timeline?limit=20`,
    `/api/v1/dlq?include_replayed=true`,
    `/metrics`,
  ]) {
    const r = await fetch(`${API}${path}`);
    if (path === '/metrics') {
      log(`${path} -> ${r.status} (${(await r.text()).split('\n').length} lines)`);
    } else {
      log(`${path} -> ${r.status}`, await r.json().catch(() => '<non-json>'));
    }
  }
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
