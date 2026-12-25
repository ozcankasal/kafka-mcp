import { allow, testGateway } from './harness.ts';
import { isLeftover } from './names.ts';

const LEFT = { topic: /^(test|orders\.dev\.e2e)\./, group: /^test-/ };

/** Removes the topics and groups that this run left behind. Another one may still be using its own. */
async function sweep(): Promise<void> {
  const gateway = testGateway();
  const sweeper = gateway.caller('sweeper', [allow(['*'])]);
  try {
    for (const kind of ['group', 'topic'] as const) {
      const list = await gateway.ok(sweeper, `kafka_list_${kind}s`, { limit: 200 });
      const names = (list[`${kind}s`] as Record<string, string>[]).map(item => item[kind] ?? item.name!);
      await Promise.allSettled(
        names
          .filter(name => LEFT[kind].test(name) && isLeftover(name))
          .map(name => gateway.approved(sweeper, `kafka_delete_${kind}`, { [kind]: name })),
      );
    }
  } finally {
    await gateway.close();
  }
}

/** Vitest and Playwright call this before the run, and what it returns after it. */
export default () => sweep;
