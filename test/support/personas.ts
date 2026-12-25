import type { Caller, Via } from '../../src/core/pipeline.ts';
import type { Grant, Role } from '../../src/core/policy.ts';
import type { Gateway } from '../../src/gateway.ts';

/** The people and the agent that the persona tests, the browser tests and the demo share. */
const allow = (actions: string[], resources: string[], extra: Partial<Grant> = {}): Grant => ({
  effect: 'allow',
  actions,
  clusters: ['*'],
  resources,
  ...extra,
});

const ROLES: Role[] = [
  {
    name: 'orders-developer',
    description: 'Works on the orders service. Writes to its test topics only.',
    grants: [
      allow(['topics.read', 'records.read', 'schemas.read'], ['topic:orders.*', 'subject:orders.*']),
      allow(['groups.read'], ['group:billing-service']),
      allow(['records.produce'], ['topic:orders.dev.*'], { requires: 'confirm' }),
    ],
  },
  {
    name: 'on-call',
    description:
      'Sees the whole platform. Moves offsets and changes order topics with approval, offsets also alone in an emergency.',
    grants: [
      allow(['*.read'], ['*']),
      allow(['topics.configs.alter'], ['topic:orders.*'], { requires: 'approval' }),
      allow(['groups.offsets.alter'], ['group:billing-service', 'group:test-*'], {
        requires: 'approval',
        breakGlass: true,
      }),
    ],
  },
  {
    name: 'customer-analyst',
    description: 'Counts and compares customers. Contact details are masked.',
    grants: [allow(['topics.read', 'records.read'], ['topic:customers.*'], { maxRecords: 100 })],
  },
  {
    name: 'reorder-agent',
    description: 'Watches orders and may ask for a longer or shorter retention.',
    grants: [
      allow(['topics.read', 'records.read'], ['topic:orders.*']),
      allow(['topics.configs.alter'], ['topic:orders.*'], { requires: 'approval' }),
    ],
  },
];

const PEOPLE = {
  aylin: { name: 'Aylin', roles: ['platform-admin'] },
  deniz: { name: 'Deniz', roles: ['on-call'] },
  elif: { name: 'Elif', roles: ['orders-developer'] },
  ines: { name: 'Ines', roles: ['auditor'] },
  mert: { name: 'Mert', roles: ['customer-analyst'] },
} as const;

export type Persona = keyof typeof PEOPLE | 'bot';

export interface Cast {
  id: Record<Persona, string>;
  /** Looked up again on every use, as the gateway does for every request. */
  as(who: Persona, via?: Via): Caller;
}

export function castOf(gateway: Gateway): Cast {
  const { directory } = gateway;
  for (const role of ROLES) directory.saveRole(role);
  const id = {} as Record<Persona, string>;
  for (const [key, { name, roles }] of Object.entries(PEOPLE)) {
    id[key as Persona] = directory.createPrincipal({ kind: 'human', name, roles: [...roles] }).id;
  }
  id.bot = directory.createPrincipal({
    kind: 'agent',
    name: 'reorder-bot',
    ownerId: id.deniz,
    roles: ['reorder-agent'],
  }).id;
  return {
    id,
    as: (who, via = 'mcp') => ({
      ...directory.access(id[who])!,
      via,
      credentialId: `test-${who}`,
      client: 'persona-test/1.0',
    }),
  };
}
