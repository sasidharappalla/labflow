const API = process.env.API_URL ?? 'http://localhost:3000';

async function main(): Promise<void> {
  const list = await fetch(`${API}/api/v1/dlq?limit=10`);
  const body = (await list.json()) as { items: Array<{ id: string; event_id: string }> };
  if (!body.items?.length) {
    console.log('no DLQ items to replay');
    return;
  }
  for (const item of body.items) {
    const r = await fetch(`${API}/api/v1/dlq/${item.id}/replay`, { method: 'POST' });
    console.log(`replay ${item.id} (${item.event_id}) -> ${r.status}`);
  }
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
