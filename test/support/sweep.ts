import { allow, testGateway } from './harness.ts';

const LEFT = { topic: /^(test|orders\.dev\.e2e)\./, group: /^test-/ };

/** Removes the topics and groups that the live tests and the browser tests left behind. */
export async function teardown(): Promise<void> {
  const gateway = testGateway();
  const sweeper = gateway.caller('sweeper', [allow(['*'])]);
  try {
    for (const kind of ['group', 'topic'] as const) {
      const list = await gateway.ok(sweeper, `kafka_list_${kind}s`, { limit: 200 });
      const names = (list[`${kind}s`] as Record<string, string>[]).map(item => item[kind] ?? item.name!);
      await Promise.allSettled(
        names
          .filter(name => LEFT[kind].test(name))
          .map(name => gateway.approved(sweeper, `kafka_delete_${kind}`, { [kind]: name })),
      );
    }
  } finally {
    await gateway.close();
  }
}

export default teardown;
