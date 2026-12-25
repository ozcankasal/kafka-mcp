import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { parseArgs } from 'node:util';
import { serve } from '@hono/node-server';
import { parseConfig } from '../../src/config.ts';
import { createGateway } from '../../src/gateway.ts';
import { createApp } from '../../src/http/app.ts';
import { developmentCluster } from './harness.ts';
import { castOf, type Persona } from './personas.ts';

/**
 * A gateway in front of the development cluster that already knows some people and an
 * agent. The browser tests use it, and `npm run demo` starts it to look around.
 * Everything it stores is gone when it stops.
 */
const { values } = parseArgs({
  options: { port: { type: 'string', default: '8790' }, traffic: { type: 'boolean', default: false } },
});
const port = Number(values.port);
const url = `http://localhost:${port}`;
const dataDir = mkdtempSync(join(tmpdir(), 'kafka-mcp-demo-'));
const root = resolve(import.meta.dirname, '../..');

const config = parseConfig(
  {
    server: { port, data_dir: dataDir, public_url: url },
    clusters: [{ ...developmentCluster, environment: 'development' }],
  },
  root,
);
const gateway = createGateway(config, event => {
  if (event.level === 'error') console.error(JSON.stringify(event));
});
gateway.directory.seed();
const cast = castOf(gateway);

if (values.traffic) {
  const run = (who: Persona, operation: string, input: object) =>
    gateway.pipeline.execute(cast.as(who), operation, input);
  for (let i = 0; i < 12; i++) await run('bot', 'kafka_read_records', { topic: 'orders.created', limit: 3 });
  await run('elif', 'kafka_read_records', { topic: 'orders.created', limit: 5 });
  await run('elif', 'kafka_read_records', { topic: 'payments.settled', limit: 5 });
  await run('mert', 'kafka_read_records', { topic: 'customers.profile', limit: 50 });
  await run('deniz', 'kafka_check_health', {});
  await run('deniz', 'kafka_describe_groups', { groups: ['billing-service'] });
  await run('deniz', 'kafka_alter_group_offsets', {
    group: 'billing-service',
    topic: 'orders.created',
    to: 'latest',
    reason: 'The backlog is from the outage on Tuesday and was billed by hand.',
  });
  await run('bot', 'kafka_delete_topic', { topic: 'orders.created' });
  await run('bot', 'kafka_alter_topic_configs', {
    topic: 'orders.created',
    set: { 'retention.ms': '86400000' },
    reason: 'Reordering only looks at the last day.',
  });
}

const people = ['aylin', 'deniz', 'elif', 'ines', 'mert'] as const;
const links = Object.fromEntries(
  people.map(who => [who, `${url}/welcome#${gateway.directory.createInvite(cast.id[who]).code}`]),
);
const tokens = Object.fromEntries(
  Object.entries(cast.id).map(([who, id]) => [
    who,
    gateway.directory.issueToken({ principalId: id, name: 'demo', days: 7, createdBy: id }).token,
  ]),
);

const server = serve(
  { fetch: createApp(gateway, join(root, 'console/dist')).fetch, port, hostname: '127.0.0.1' },
  () => console.log(JSON.stringify({ url, links, tokens, id: cast.id })),
);
for (const signal of ['SIGINT', 'SIGTERM'] as const) {
  process.once(signal, async () => {
    server.close();
    if ('closeAllConnections' in server) server.closeAllConnections();
    await gateway.close();
    rmSync(dataDir, { recursive: true, force: true });
    process.exit(0);
  });
}
