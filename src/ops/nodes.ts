import { z } from 'zod';
import { addRaftVoterV0, removeRaftVoterV0, unregisterControllerV0 } from '../kafka/codecs/admin.ts';
import { missing, onCluster, precondition, until, write } from './define.ts';
import { brokers, describeQuorum } from './shared.ts';

export const unregisterNode = write({
  name: 'kafka_unregister_node',
  title: 'Unregister node',
  description:
    'Remove a decommissioned broker or controller from the cluster metadata. The node must be stopped for good.',
  toolset: 'nodes',
  action: 'cluster.nodes.alter',
  identity: 'admin',
  destructive: true,
  idempotent: true,
  risky: true,
  noBreakGlass: true,
  input: z.object({ kind: z.enum(['broker', 'controller']), id: z.number().int().min(0) }),
  example: { kind: 'broker', id: 7 },
  needs: () => [onCluster('cluster.nodes.alter')],
  plan: async ({ kafka }, input) => {
    if (input.kind === 'broker') {
      const [metadata, nodes] = await Promise.all([kafka.metadata(null), brokers(kafka)]);
      const broker = nodes.find(b => b.id === input.id);
      if (!broker) throw missing('Broker', String(input.id), 'kafka_describe_cluster');
      precondition(broker.state === 'down', `Broker ${input.id} is running. Stop it for good first.`);
      const holding = metadata.topics.filter(t => t.partitions.some(p => p.replicaNodes.includes(input.id)));
      precondition(
        holding.length === 0,
        `Broker ${input.id} still holds replicas of ${holding
          .slice(0, 5)
          .map(t => t.name)
          .join(', ')}. Move them first with kafka_reassign_partitions and drain: [${input.id}].`,
      );
    } else {
      const { voters } = await describeQuorum(kafka);
      precondition(
        !voters.some(v => v.id === input.id),
        `Controller ${input.id} still votes in the quorum. Remove the voter first.`,
      );
    }
    return {
      plan: {
        title: `Unregister ${input.kind} ${input.id}`,
        changes: [{ what: `${input.kind} ${input.id}`, before: 'registered', after: null }],
        warnings: ['If the node starts again, it registers itself again.'],
        irreversible: true,
        validated_by: 'gateway' as const,
      },
      binds: { kind: input.kind, id: input.id },
      state: null,
    };
  },
  apply: async ({ kafka, writer }, input) => {
    const options = { operation: `unregistering ${input.kind} ${input.id}` };
    if (input.kind === 'controller') {
      await writer.call(unregisterControllerV0, [input.id], options);
      // Kafka lists registered controllers to other controllers only, so there is nothing to read back.
      return { status: 'accepted_pending', summary: `Kafka accepted to unregister controller ${input.id}.` };
    }
    await writer.call('UnregisterBroker', [input.id], options);
    const gone = await until(async () => !(await brokers(kafka)).some(b => b.id === input.id));
    return {
      status: gone ? 'verified' : 'accepted_pending',
      summary: `Broker ${input.id} is ${gone ? 'no longer registered' : 'being unregistered'}.`,
    };
  },
});

export const alterQuorumVoters = write({
  name: 'kafka_alter_quorum_voters',
  title: 'Change quorum voters',
  description:
    'Add a controller that already follows the metadata log to the voters of the quorum, or remove one. One change at a time.',
  toolset: 'nodes',
  action: 'cluster.nodes.alter',
  identity: 'admin',
  destructive: true,
  idempotent: true,
  risky: true,
  noBreakGlass: true,
  input: z.object({
    change: z.enum(['add', 'remove']),
    id: z.number().int().min(0),
    directory_id: z.string().describe('Directory id of the voter, see kafka_describe_cluster.'),
    listeners: z
      .array(z.object({ name: z.string(), host: z.string(), port: z.number().int().min(1).max(65_535) }))
      .optional()
      .describe('Controller endpoints, for add.'),
  }),
  example: {
    change: 'add',
    id: 4,
    directory_id: 'dcb7b1f0-6d0b-4c3a-9f0c-6b7a1f0f7f11',
    listeners: [{ name: 'CONTROLLER', host: 'kafka-4', port: 9093 }],
  },
  needs: () => [onCluster('cluster.nodes.alter')],
  plan: async ({ kafka }, input) => {
    const quorum = await describeQuorum(kafka);
    const voters = quorum.voters.map(v => v.id);
    const voter = quorum.voters.find(v => v.id === input.id);
    const after = input.change === 'add' ? [...voters, input.id] : voters.filter(v => v !== input.id);
    const warnings: string[] = [];
    if (input.change === 'add') {
      precondition(input.listeners?.length, 'Adding a voter needs its controller endpoints.');
      precondition(!voter, `Controller ${input.id} is a voter already.`);
      const observer = quorum.observers.find(o => o.id === input.id && o.directory_id === input.directory_id);
      precondition(observer, `Controller ${input.id} does not follow the metadata log yet. Start it first.`);
      precondition(
        observer.lag < 1_000,
        `Controller ${input.id} is ${observer.lag} entries behind. Let it catch up first.`,
      );
    } else {
      precondition(
        voter?.directory_id === input.directory_id,
        `Voter ${input.id} with that directory id does not exist.`,
      );
      precondition(after.length > 0, 'The last voter cannot be removed.');
      const healthy = quorum.voters.filter(
        v => v.id !== input.id && (v.last_caught_up_ms_ago ?? 0) < 10_000,
      ).length;
      precondition(
        healthy > after.length / 2,
        'The remaining voters would have no majority. The cluster would stop.',
      );
    }
    if (after.length % 2 === 0)
      warnings.push(`${after.length} voters tolerate no more failures than ${after.length - 1}.`);
    return {
      plan: {
        title: `${input.change === 'add' ? 'Add' : 'Remove'} quorum voter ${input.id}`,
        changes: [{ what: 'voters', before: voters.join(', '), after: after.join(', ') }],
        warnings,
        validated_by: 'gateway' as const,
      },
      binds: { voters: quorum.voters.map(v => [v.id, v.directory_id]) },
      state: (await kafka.metadata([])).clusterId,
    };
  },
  apply: async ({ kafka, writer }, input, { state: clusterId }) => {
    const options = { operation: `changing quorum voter ${input.id}` };
    if (input.change === 'add') {
      await writer.call(
        addRaftVoterV0,
        [clusterId, 30_000, input.id, input.directory_id, input.listeners ?? []],
        options,
      );
    } else {
      await writer.call(removeRaftVoterV0, [clusterId, input.id, input.directory_id], options);
    }
    const done = await until(async () => {
      const present = (await describeQuorum(kafka)).voters.some(v => v.id === input.id);
      return present === (input.change === 'add');
    });
    return {
      status: done ? 'verified' : 'accepted_pending',
      summary: `Controller ${input.id} ${input.change === 'add' ? 'votes' : 'no longer votes'} in the quorum.`,
    };
  },
});
