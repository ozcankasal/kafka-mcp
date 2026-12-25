/**
 * What this gateway does with every client-facing API of Kafka 4.4, Connect and Schema Registry.
 * The live tests fail when a row marked "yes" or "part" is never called, when a call has no row,
 * and when the broker offers an API that is not listed here.
 */
export type Support =
  /** Offered, with everything that people usually need from it. */
  | 'yes'
  /** On purpose only a part. The note says which. */
  | 'part'
  /** Used under the hood, not offered by itself. */
  | 'internal'
  /** Left out. The note says why. */
  | 'no';

export interface KafkaApi {
  key: number;
  name: string;
  support: Support;
  operations: string[];
  note?: string;
}

const api = (key: number, name: string, support: Support, operations: string, note?: string): KafkaApi => ({
  key,
  name,
  support,
  operations: operations ? operations.split(' ').map(o => `kafka_${o}`) : [],
  ...(note ? { note } : {}),
});

const MEMBER =
  'Part of being a long-lived group member. An agent that joins a group would trigger rebalances.';
const BROKER_STATE = 'Brokers keep share group state with it. Clients have no use for it.';

export const KAFKA_APIS: KafkaApi[] = [
  api(0, 'Produce', 'yes', 'produce_records'),
  api(1, 'Fetch', 'yes', 'read_records', 'Reads without joining a group, so no offset ever moves.'),
  api(2, 'ListOffsets', 'yes', 'get_offsets describe_topics describe_groups alter_group_offsets'),
  api(3, 'Metadata', 'yes', 'list_topics describe_topics describe_cluster'),
  api(8, 'OffsetCommit', 'yes', 'alter_group_offsets'),
  api(9, 'OffsetFetch', 'yes', 'describe_groups list_groups'),
  api(10, 'FindCoordinator', 'yes', 'describe_groups describe_transactions'),
  api(11, 'JoinGroup', 'no', '', MEMBER),
  api(12, 'Heartbeat', 'no', '', MEMBER),
  api(13, 'LeaveGroup', 'yes', 'remove_group_members'),
  api(14, 'SyncGroup', 'no', '', MEMBER),
  api(15, 'DescribeGroups', 'yes', 'describe_groups', 'Classic groups.'),
  api(16, 'ListGroups', 'yes', 'list_groups', 'Classic, consumer, share and streams groups.'),
  api(17, 'SaslHandshake', 'internal', '', 'Signing in with SASL.'),
  api(18, 'ApiVersions', 'yes', 'describe_cluster', 'Also reports finalized feature levels.'),
  api(19, 'CreateTopics', 'yes', 'create_topic', 'Kafka validates every plan first.'),
  api(
    20,
    'DeleteTopics',
    'yes',
    'delete_topic',
    'By topic id, so a topic that was recreated meanwhile is safe.',
  ),
  api(21, 'DeleteRecords', 'yes', 'delete_records'),
  api(
    22,
    'InitProducerId',
    'part',
    'abort_transaction produce_records',
    'For idempotent writes and one-shot transactions, and to fence a producer.',
  ),
  api(
    23,
    'OffsetForLeaderEpoch',
    'yes',
    'get_offsets',
    'Finds where logs diverged after an unclean election.',
  ),
  api(24, 'AddPartitionsToTxn', 'part', 'produce_records', 'One-shot transactions with atomic: true.'),
  api(25, 'AddOffsetsToTxn', 'no', '', 'Only useful inside a running consume-process-produce loop.'),
  api(26, 'EndTxn', 'part', 'produce_records', 'One-shot transactions with atomic: true.'),
  api(
    27,
    'WriteTxnMarkers',
    'part',
    'abort_hanging_transaction',
    'Abort only. Committing by hand could expose half-written data.',
  ),
  api(28, 'TxnOffsetCommit', 'no', '', 'Only useful inside a running consume-process-produce loop.'),
  api(29, 'DescribeAcls', 'yes', 'list_acls'),
  api(30, 'CreateAcls', 'yes', 'create_acls'),
  api(31, 'DeleteAcls', 'yes', 'delete_acls', 'The plan lists every ACL that would go.'),
  api(
    32,
    'DescribeConfigs',
    'yes',
    'describe_configs',
    'Topics, brokers, broker loggers, groups and client metrics.',
  ),
  api(
    33,
    'AlterConfigs',
    'no',
    '',
    'Silently resets every setting that is left out. IncrementalAlterConfigs replaces it.',
  ),
  api(34, 'AlterReplicaLogDirs', 'yes', 'move_log_dirs'),
  api(
    35,
    'DescribeLogDirs',
    'yes',
    'describe_log_dirs check_health',
    'Sizes, free space, lag and replicas that move in.',
  ),
  api(36, 'SaslAuthenticate', 'internal', '', 'Signing in with SASL.'),
  api(37, 'CreatePartitions', 'yes', 'add_partitions'),
  api(
    38,
    'CreateDelegationToken',
    'part',
    'manage_delegation_token',
    'The token itself appears once, in the console, never in a tool result.',
  ),
  api(
    39,
    'RenewDelegationToken',
    'part',
    'manage_delegation_token',
    'Kafka allows it to the owner and the renewers of a token, so only for tokens made here.',
  ),
  api(
    40,
    'ExpireDelegationToken',
    'part',
    'manage_delegation_token',
    'Kafka allows it to the owner and the renewers of a token, so only for tokens made here.',
  ),
  api(41, 'DescribeDelegationToken', 'yes', 'list_credentials', 'Without the secret part.'),
  api(42, 'DeleteGroups', 'yes', 'delete_group'),
  api(43, 'ElectLeaders', 'yes', 'elect_leaders', 'Preferred, also for all topics at once, and unclean.'),
  api(44, 'IncrementalAlterConfigs', 'yes', 'alter_topic_configs alter_cluster_configs'),
  api(
    45,
    'AlterPartitionReassignments',
    'yes',
    'reassign_partitions',
    'By hand, by draining brokers, with a throttle, and cancelling.',
  ),
  api(46, 'ListPartitionReassignments', 'yes', 'list_reassignments'),
  api(47, 'OffsetDelete', 'yes', 'delete_group_offsets'),
  api(48, 'DescribeClientQuotas', 'yes', 'describe_quotas'),
  api(49, 'AlterClientQuotas', 'yes', 'alter_quotas'),
  api(50, 'DescribeUserScramCredentials', 'yes', 'list_credentials'),
  api(
    51,
    'AlterUserScramCredentials',
    'part',
    'alter_scram_user',
    'The gateway generates the password. It appears once, in the console.',
  ),
  api(55, 'DescribeQuorum', 'yes', 'describe_cluster check_health'),
  api(57, 'UpdateFeatures', 'yes', 'update_features'),
  api(
    60,
    'DescribeCluster',
    'yes',
    'describe_cluster check_health',
    'Also finds registered brokers that are down.',
  ),
  api(61, 'DescribeProducers', 'yes', 'describe_producers find_hanging_transactions'),
  api(64, 'UnregisterBroker', 'yes', 'unregister_node'),
  api(65, 'DescribeTransactions', 'yes', 'describe_transactions'),
  api(66, 'ListTransactions', 'yes', 'list_transactions find_hanging_transactions'),
  api(68, 'ConsumerGroupHeartbeat', 'no', '', MEMBER),
  api(
    69,
    'ConsumerGroupDescribe',
    'yes',
    'describe_groups',
    'Groups on the consumer protocol of KIP-848, with the assignment they are moving to.',
  ),
  api(71, 'GetTelemetrySubscriptions', 'no', '', 'Client libraries report their own metrics with it.'),
  api(72, 'PushTelemetry', 'no', '', 'Client libraries report their own metrics with it.'),
  api(74, 'ListConfigResources', 'yes', 'describe_configs', 'Finds client metrics and group settings.'),
  api(
    75,
    'DescribeTopicPartitions',
    'yes',
    'describe_topics',
    'Adds eligible leader replicas, and the last known ones.',
  ),
  api(76, 'ShareGroupHeartbeat', 'part', 'consume_shared', 'One short session per call.'),
  api(77, 'ShareGroupDescribe', 'yes', 'describe_groups'),
  api(78, 'ShareFetch', 'part', 'consume_shared', 'One short session per call.'),
  api(79, 'ShareAcknowledge', 'part', 'consume_shared', 'Accept, release or reject.'),
  api(80, 'AddRaftVoter', 'yes', 'alter_quorum_voters'),
  api(81, 'RemoveRaftVoter', 'yes', 'alter_quorum_voters'),
  api(83, 'InitializeShareGroupState', 'no', '', BROKER_STATE),
  api(84, 'ReadShareGroupState', 'no', '', BROKER_STATE),
  api(85, 'WriteShareGroupState', 'no', '', BROKER_STATE),
  api(86, 'DeleteShareGroupState', 'no', '', BROKER_STATE),
  api(87, 'ReadShareGroupStateSummary', 'no', '', BROKER_STATE),
  api(88, 'StreamsGroupHeartbeat', 'no', '', MEMBER),
  api(89, 'StreamsGroupDescribe', 'yes', 'describe_groups', 'With topology and tasks.'),
  api(90, 'DescribeShareGroupOffsets', 'yes', 'describe_groups'),
  api(91, 'AlterShareGroupOffsets', 'yes', 'alter_group_offsets'),
  api(92, 'DeleteShareGroupOffsets', 'yes', 'delete_group_offsets'),
  api(
    93,
    'StreamsGroupTopologyDescriptionUpdate',
    'no',
    '',
    'Kafka Streams pushes its own topology with it.',
  ),
  api(94, 'UnregisterController', 'yes', 'unregister_node'),
];

export interface RestEndpoint {
  method: string;
  path: string;
  support: 'yes' | 'no';
  operations: string[];
  note?: string;
}

const rest = (route: string, operations: string, note?: string): RestEndpoint => {
  const [method = '', path = ''] = route.split(' ');
  return {
    method,
    path,
    support: operations ? 'yes' : 'no',
    operations: operations ? operations.split(' ').map(o => `kafka_${o}`) : [],
    ...(note ? { note } : {}),
  };
};

export const CONNECT_ENDPOINTS: RestEndpoint[] = [
  rest('GET /', 'describe_connect'),
  rest('GET /health', 'describe_connect'),
  rest('GET /connectors', 'list_connectors', 'Expanded with status and info.'),
  rest('POST /connectors', 'apply_connector', 'New connectors, optionally paused or stopped.'),
  rest('GET /connectors/{name}', 'describe_connector', 'Settings that may hold secrets are masked.'),
  rest('GET /connectors/{name}/config', '', 'Part of GET /connectors/{name}.'),
  rest('PUT /connectors/{name}/config', 'apply_connector'),
  rest('PATCH /connectors/{name}/config', 'apply_connector', 'With merge: true.'),
  rest('GET /connectors/{name}/status', 'describe_connector control_connector'),
  rest('GET /connectors/{name}/tasks', '', 'Repeats settings, secrets included. Status covers the tasks.'),
  rest('GET /connectors/{name}/tasks/{task}/status', '', 'Part of the connector status.'),
  rest('POST /connectors/{name}/tasks', '', 'Internal to the workers.'),
  rest('PUT /connectors/{name}/fence', '', 'Internal to the workers.'),
  rest('PUT /connectors/{name}/pause', 'control_connector'),
  rest('PUT /connectors/{name}/resume', 'control_connector'),
  rest('PUT /connectors/{name}/stop', 'control_connector'),
  rest('POST /connectors/{name}/restart', 'control_connector', 'With its tasks, or only the failed ones.'),
  rest('POST /connectors/{name}/tasks/{task}/restart', 'control_connector'),
  rest('DELETE /connectors/{name}', 'delete_connector'),
  rest('GET /connectors/{name}/topics', 'describe_connector'),
  rest('PUT /connectors/{name}/topics/reset', 'control_connector'),
  rest('GET /connectors/{name}/offsets', 'describe_connector'),
  rest('PATCH /connectors/{name}/offsets', 'alter_connector_offsets'),
  rest('DELETE /connectors/{name}/offsets', 'alter_connector_offsets'),
  rest('GET /connector-plugins', 'list_connector_plugins'),
  rest('GET /connector-plugins/{plugin}/config', 'list_connector_plugins'),
  rest(
    'PUT /connector-plugins/{plugin}/config/validate',
    'apply_connector',
    'Connect validates every plan first.',
  ),
  rest('GET /admin/loggers', 'describe_connect'),
  rest('GET /admin/loggers/{logger}', '', 'Part of GET /admin/loggers.'),
  rest('PUT /admin/loggers/{logger}', 'alter_connect_logger'),
];

export const SCHEMA_REGISTRY_ENDPOINTS: RestEndpoint[] = [
  rest('GET /subjects', 'list_subjects'),
  rest(
    'POST /subjects/{subject}',
    'check_schema register_schema',
    'Finds a schema that is already registered.',
  ),
  rest('GET /subjects/{subject}/versions', 'get_schema delete_schema'),
  rest('GET /subjects/{subject}/versions/{version}', 'get_schema'),
  rest('GET /subjects/{subject}/versions/{version}/referencedby', 'get_schema'),
  rest('POST /subjects/{subject}/versions', 'register_schema'),
  rest('DELETE /subjects/{subject}', 'delete_schema', 'Soft first, permanent on request.'),
  rest('DELETE /subjects/{subject}/versions/{version}', 'delete_schema'),
  rest('GET /schemas', '', 'Covered by GET /subjects, one subject at a time.'),
  rest('GET /schemas/types', '', 'The three types that kafka_register_schema offers.'),
  rest(
    'GET /schemas/ids/{id}',
    '',
    'Covered by GET /schemas/ids/{id}/versions, which also says whose rights apply.',
  ),
  rest('GET /schemas/ids/{id}/versions', 'get_schema', 'By the id that is found in a record.'),
  rest(
    'POST /compatibility/subjects/{subject}/versions',
    'check_schema',
    'With the reasons for every conflict.',
  ),
  rest(
    'POST /compatibility/subjects/{subject}/versions/{version}',
    '',
    'Checks against one version only. Registering checks what the rules ask for.',
  ),
  rest('GET /config', 'list_subjects'),
  rest('GET /config/{subject}', 'get_schema'),
  rest('PUT /config', 'set_schema_compatibility'),
  rest('PUT /config/{subject}', 'set_schema_compatibility'),
  rest('DELETE /config/{subject}', 'set_schema_compatibility', 'With INHERIT.'),
  rest('GET /mode', 'list_subjects'),
  rest('GET /mode/{subject}', 'set_schema_compatibility'),
  rest('PUT /mode', 'set_schema_compatibility'),
  rest('PUT /mode/{subject}', 'set_schema_compatibility'),
  rest('DELETE /mode/{subject}', 'set_schema_compatibility', 'With INHERIT.'),
  rest('GET /contexts', '', 'Specific to Schema Linking of Confluent.'),
  rest('GET /exporters', '', 'Specific to Schema Linking of Confluent.'),
  rest('GET /dek-registry/v1/keks', '', 'Encryption keys have no place in an assistant.'),
];

/** Which row a request belongs to. */
export function endpointOf(rows: RestEndpoint[], method: string, path: string): RestEndpoint | undefined {
  const parts = path.split('/');
  const fits = (row: RestEndpoint) => {
    const pattern = row.path.split('/');
    return pattern.length === parts.length && pattern.every((p, i) => p.startsWith('{') || p === parts[i]);
  };
  const candidates = rows.filter(row => row.method === method && fits(row));
  // The most literal pattern wins: /connectors/{name}/tasks before /connectors/{name}/{x}.
  return candidates.toSorted((a, b) => a.path.split('{').length - b.path.split('{').length)[0];
}

export interface ApiDifference {
  key: number;
  name: string;
}

/** Compares the registry with what a broker says it supports. */
export function compareWithBroker(keys: { apiKey: number; name?: string }[]): {
  unknown_to_gateway: ApiDifference[];
  missing_on_broker: ApiDifference[];
} {
  const offered = new Set(keys.map(k => k.apiKey));
  const known = new Set(KAFKA_APIS.map(a => a.key));
  // These two only appear when the broker has a telemetry receiver.
  const optional = new Set([71, 72]);
  return {
    unknown_to_gateway: keys
      .filter(k => !known.has(k.apiKey))
      .map(k => ({ key: k.apiKey, name: k.name ?? 'unknown' })),
    missing_on_broker: KAFKA_APIS.filter(
      a => !offered.has(a.key) && !optional.has(a.key) && a.support !== 'no',
    ).map(a => ({ key: a.key, name: a.name })),
  };
}
