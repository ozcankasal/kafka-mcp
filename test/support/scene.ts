import type { Caller } from '../../src/core/pipeline.ts';
import { openTransaction, startConsumer } from './clients.ts';
import { eventually, type TestGateway } from './harness.ts';

/** Examples that cannot run, and why. */
export const NOT_IN_A_HEALTHY_CLUSTER: Record<string, string> = {
  kafka_unregister_node: 'There is no node to remove while all of them run.',
  kafka_alter_quorum_voters: 'The example adds a fourth controller, which is not running.',
};

export interface Scene {
  /** The example of an operation, with ids that only exist here put in. */
  input(name: string, example: object): object;
  close(): Promise<void>;
}

/** Makes everything exist that the examples in the reference mention, beyond what the seed creates. */
export async function setTheScene(gateway: TestGateway, admin: Caller): Promise<Scene> {
  const make = async (name: string, input: object) => {
    const { status } = await gateway.approved(admin, name, input);
    if (status !== 'verified' && status !== 'accepted_pending') throw new Error(`${name}: ${status}`);
  };
  const scratch = 'orders.dev.scratch';
  const connectors = [
    ['shipped-to-file', 'RUNNING'],
    ['shipped-archive', 'STOPPED'],
  ];
  const reads = [
    { group: 'billing-service-old', topic: scratch },
    { group: 'billing-service-old', topic: 'orders.shipped' },
  ];
  const subjects = ['orders.created-value', 'orders.legacy-value'];
  const acl = {
    resource_type: 'group',
    resource_name: 'reporting-old',
    principal: 'User:reporting-old',
    operation: 'read',
  };
  const close = async () => {
    const undo: [string, object][] = [
      ...connectors.map(([connector]): [string, object] => ['kafka_delete_connector', { connector }]),
      ['kafka_delete_acls', { acls: [acl] }],
      ['kafka_delete_group', { group: 'billing-service-old' }],
      ['kafka_delete_group', { group: 'shipping-service' }],
      ...subjects.flatMap((subject): [string, object][] => [
        ['kafka_delete_schema', { subject }],
        ['kafka_delete_schema', { subject, permanent: true }],
      ]),
      ['kafka_delete_topic', { topic: scratch }],
    ];
    // One after the other and whatever happens: some of it may never have been made.
    for (const [name, input] of undo) await gateway.approved(admin, name, input).catch(() => {});
  };
  await close();

  await make('kafka_create_topic', { topic: scratch, partitions: 3, replication: 3 });
  await make('kafka_produce_records', {
    topic: scratch,
    records: Array.from({ length: 12 }, (_, i) => ({ key: `order-${i}`, value: { id: `order-${i}` } })),
  });
  const schema = (...fields: string[]) =>
    JSON.stringify({
      type: 'record',
      name: 'Order',
      fields: fields.map(name => ({ name, type: 'string', default: '' })),
    });
  await Promise.all([
    ...reads.map(at => make('kafka_alter_group_offsets', { ...at, to: 'earliest' })),
    make('kafka_create_acls', { acls: [acl] }),
    ...connectors.map(([connector, initial_state]) =>
      make('kafka_apply_connector', {
        connector,
        initial_state,
        config: {
          'connector.class': 'org.apache.kafka.connect.file.FileStreamSinkConnector',
          'tasks.max': '1',
          topics: 'orders.shipped',
          file: `/tmp/${connector}.txt`,
          'value.converter': 'org.apache.kafka.connect.storage.StringConverter',
        },
      }),
    ),
    ...subjects.map(subject => make('kafka_register_schema', { subject, schema: schema('id', 'status') })),
  ]);
  const { producerId } = await openTransaction(
    gateway.pool.kafka(gateway.pool.clusters[0]!, 'operator'),
    scratch,
    'still open',
    'payments-exactly-once-0',
    600_000,
  );
  // Another order of the same replicas makes another one the preferred leader. The leader stays.
  const { topics } = await gateway.ok(admin, 'kafka_describe_topics', { topics: [scratch] });
  const [first, ...others] = topics[0].partitions[0].replicas;
  await make('kafka_reassign_partitions', { topic: scratch, replicas: { 0: [...others, first] } });
  const member = await startConsumer('shipping-service', 'orders.shipped', {
    groupInstanceId: 'shipping-pod-3',
  });
  await eventually(async () => {
    const reply = await gateway.pipeline.execute(admin, 'kafka_describe_groups', {
      groups: ['shipping-service'],
    });
    return reply.ok && (reply.data as any).groups[0].state === 'Stable';
  });
  const { change_request } = await gateway.ok(admin, 'kafka_delete_topic', {
    topic: scratch,
    reason: 'Nobody has used it since the migration.',
  });

  return {
    input: (name, example) => {
      if (name === 'kafka_get_change_request') return { ...example, id: change_request.id };
      if (name === 'kafka_abort_hanging_transaction') return { ...example, producer_id: String(producerId) };
      return example;
    },
    close: async () => {
      await member.stop();
      await make('kafka_abort_transaction', { id: 'payments-exactly-once-0' });
      await close();
    },
  };
}
