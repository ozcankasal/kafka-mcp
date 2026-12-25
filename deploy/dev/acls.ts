/**
 * Kafka rights of the gateway's three identities, and of the sample applications.
 * This is the list to copy when you connect the gateway to your own cluster.
 */
type Entry = [
  permission: 'ALLOW' | 'DENY',
  principal: string,
  type: string,
  name: string,
  operations: string[],
];

const TOPIC = 2;
const CODES = {
  type: { TOPIC, GROUP: 3, CLUSTER: 4, TRANSACTIONAL_ID: 5, USER: 7 } as Record<string, number>,
  operation: {
    READ: 3,
    WRITE: 4,
    CREATE: 5,
    DELETE: 6,
    ALTER: 7,
    DESCRIBE: 8,
    DESCRIBE_CONFIGS: 10,
    ALTER_CONFIGS: 11,
    CREATE_TOKENS: 13,
    DESCRIBE_TOKENS: 14,
  } as Record<string, number>,
};

/** Looks at everything, changes nothing. Cannot join a group, so it can never move an offset. */
const reader = (user: string): Entry[] => [
  ['ALLOW', user, 'CLUSTER', 'kafka-cluster', ['DESCRIBE', 'DESCRIBE_CONFIGS']],
  ['ALLOW', user, 'TOPIC', '*', ['DESCRIBE', 'DESCRIBE_CONFIGS', 'READ']],
  ['ALLOW', user, 'GROUP', '*', ['DESCRIBE', 'DESCRIBE_CONFIGS']],
  ['ALLOW', user, 'TRANSACTIONAL_ID', '*', ['DESCRIBE']],
  ['ALLOW', user, 'USER', '*', ['DESCRIBE_TOKENS']],
  // Offsets, transaction state and connector settings are not for reading.
  ['DENY', user, 'TOPIC', '__*', ['READ']],
  ['DENY', user, 'TOPIC', '_connect-*', ['READ']],
  ['DENY', user, 'TOPIC', '_schemas', ['READ']],
];

/** Topics, records and groups. Nothing that concerns the cluster or its security. */
const operator = (user: string): Entry[] => [
  ...reader(user),
  ['ALLOW', user, 'TOPIC', '*', ['CREATE', 'DELETE', 'ALTER', 'ALTER_CONFIGS', 'WRITE']],
  ['ALLOW', user, 'GROUP', '*', ['READ', 'DELETE', 'ALTER_CONFIGS']],
  ['ALLOW', user, 'TRANSACTIONAL_ID', '*', ['WRITE']],
  ['DENY', user, 'TOPIC', '__*', ['WRITE', 'DELETE', 'ALTER', 'ALTER_CONFIGS']],
  ['DENY', user, 'TOPIC', '_connect-*', ['WRITE', 'DELETE', 'ALTER', 'ALTER_CONFIGS']],
  ['DENY', user, 'TOPIC', '_schemas', ['WRITE', 'DELETE', 'ALTER', 'ALTER_CONFIGS']],
];

/** Cluster-level changes. Not a super user, and no right to read or write a single record. */
const admin = (user: string): Entry[] => [
  ['ALLOW', user, 'CLUSTER', 'kafka-cluster', ['ALTER', 'ALTER_CONFIGS', 'DESCRIBE', 'DESCRIBE_CONFIGS']],
  // ALTER_CONFIGS is for the throttle of a move, which Kafka keeps in the settings of the topic.
  ['ALLOW', user, 'TOPIC', '*', ['DESCRIBE', 'DESCRIBE_CONFIGS', 'ALTER', 'ALTER_CONFIGS']],
  ['ALLOW', user, 'GROUP', '*', ['DESCRIBE', 'DESCRIBE_CONFIGS', 'ALTER_CONFIGS']],
  ['ALLOW', user, 'USER', '*', ['CREATE_TOKENS', 'DESCRIBE_TOKENS']],
  // A token for one of these would be a way around everything above.
  ...[
    'platform-admin',
    'kafka-1',
    'kafka-2',
    'kafka-3',
    'kafka-4',
    'gateway-reader',
    'gateway-operator',
    'gateway-admin',
    'connect',
    'schema-registry',
  ].map((name): Entry => ['DENY', user, 'USER', `User:${name}`, ['CREATE_TOKENS']]),
];

const connect = (user: string): Entry[] => [
  ['ALLOW', user, 'CLUSTER', 'kafka-cluster', ['DESCRIBE']],
  ['ALLOW', user, 'TOPIC', '_connect-*', ['CREATE', 'READ', 'WRITE', 'DESCRIBE', 'DESCRIBE_CONFIGS']],
  ['ALLOW', user, 'GROUP', 'connect-*', ['READ', 'DESCRIBE', 'DELETE']],
  ['ALLOW', user, 'TOPIC', 'orders.*', ['READ', 'DESCRIBE']],
  ['ALLOW', user, 'TOPIC', 'files.*', ['READ', 'WRITE', 'CREATE', 'DESCRIBE']],
  ['ALLOW', user, 'TRANSACTIONAL_ID', 'connect-*', ['WRITE', 'DESCRIBE']],
];

const schemaRegistry = (user: string): Entry[] => [
  ['ALLOW', user, 'CLUSTER', 'kafka-cluster', ['DESCRIBE']],
  ['ALLOW', user, 'TOPIC', '_schemas', ['CREATE', 'READ', 'WRITE', 'DESCRIBE', 'DESCRIBE_CONFIGS']],
  ['ALLOW', user, 'GROUP', 'schema-registry', ['READ', 'DESCRIBE']],
];

const applications: Entry[] = [
  ['ALLOW', 'orders-service', 'TOPIC', 'orders.*', ['READ', 'WRITE', 'DESCRIBE']],
  ['ALLOW', 'orders-service', 'TRANSACTIONAL_ID', 'orders-*', ['WRITE', 'DESCRIBE']],
  ['ALLOW', 'billing-service', 'TOPIC', 'orders.*', ['READ', 'DESCRIBE']],
  ['ALLOW', 'billing-service', 'TOPIC', 'payments.*', ['READ', 'WRITE', 'DESCRIBE']],
  ['ALLOW', 'billing-service', 'GROUP', 'billing-service', ['READ', 'DESCRIBE']],
  ['ALLOW', 'word-count', 'TOPIC', 'streams-*', ['CREATE', 'READ', 'WRITE', 'DESCRIBE', 'DESCRIBE_CONFIGS']],
  ['ALLOW', 'word-count', 'GROUP', 'streams-*', ['READ', 'DESCRIBE']],
];

export function developmentAcls() {
  const entries = [
    ...reader('gateway-reader'),
    ...operator('gateway-operator'),
    ...admin('gateway-admin'),
    ...connect('connect'),
    ...schemaRegistry('schema-registry'),
    ...applications,
  ];
  return entries.flatMap(([permission, user, type, name, operations]) => {
    const prefixed = name.length > 1 && name.endsWith('*');
    return operations.map(operation => ({
      resourceType: CODES.type[type]!,
      resourceName: prefixed ? name.slice(0, -1) : name,
      resourcePatternType: prefixed ? 4 : 3,
      principal: `User:${user}`,
      host: '*',
      operation: CODES.operation[operation]!,
      permissionType: permission === 'ALLOW' ? 3 : 2,
    }));
  });
}
