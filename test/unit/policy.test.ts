import { describe, expect, it } from 'vitest';
import {
  type Action,
  combine,
  type Decision,
  decide,
  decideFor,
  type Grant,
  matchesPattern,
  mayEver,
  mayEverFor,
  type Requirement,
  type Resource,
} from '../../src/core/policy.ts';

const grant = (extra: Partial<Grant>): Grant => ({
  effect: 'allow',
  actions: ['topics.read'],
  clusters: ['*'],
  resources: ['*'],
  ...extra,
});
const role = (...grants: Grant[]) => [{ name: 'r', description: '', grants }];
const topic = (name: string): Resource => ({ type: 'topic', name });
const ask = (grants: Grant[], action: Action, resource: Resource, cluster = 'prod') =>
  decide(role(...grants), { action, cluster, resource });

describe('name patterns', () => {
  it.each([
    ['orders.*', 'orders.created', true],
    ['orders.*', 'orders', false],
    ['*.created', 'orders.created', true],
    ['a*b*c', 'a-b-b-c', true],
    ['a*b*c', 'a-c-b', false],
    ['a*a', 'a', false],
    ['orders.created', 'ordersXcreated', false],
    ['*', '__consumer_offsets', false],
    ['*offsets', '__consumer_offsets', false],
    ['__*', '__consumer_offsets', true],
  ])('%s and %s: %s', (pattern, value, expected) => {
    expect(matchesPattern(pattern, value)).toBe(expected);
  });
});

describe('decisions', () => {
  it('denies what nobody granted', () => {
    expect(decide([], { action: 'topics.read', cluster: 'x', resource: topic('a') }).allowed).toBe(false);
    expect(ask([grant({})], 'topics.delete', topic('a')).allowed).toBe(false);
  });

  it('lets a deny win over any allow, in any order and from any role', () => {
    const allow = grant({ actions: ['topics.*'] });
    const deny = grant({ effect: 'deny', actions: ['topics.delete'], resources: ['topic:payments.*'] });
    for (const grants of [
      [allow, deny],
      [deny, allow],
    ]) {
      expect(ask(grants, 'topics.delete', topic('payments.settled')).allowed).toBe(false);
      expect(ask(grants, 'topics.delete', topic('orders.created')).allowed).toBe(true);
    }
  });

  it('keeps types apart: a group pattern says nothing about topics', () => {
    const g = grant({ actions: ['*'], resources: ['group:orders.*'] });
    expect(ask([g], 'topics.read', topic('orders.created')).allowed).toBe(false);
    expect(ask([g], 'groups.read', { type: 'group', name: 'orders.x' }).allowed).toBe(true);
  });

  it('keeps clusters apart', () => {
    const g = grant({ clusters: ['staging-*'] });
    expect(ask([g], 'topics.read', topic('a'), 'staging-eu').allowed).toBe(true);
    expect(ask([g], 'topics.read', topic('a'), 'prod').allowed).toBe(false);
  });

  it('never grants raw personal data or gateway administration through a wildcard', () => {
    const everything = grant({ actions: ['*'] });
    expect(ask([everything], 'records.read_unmasked', topic('a')).allowed).toBe(false);
    expect(ask([grant({ actions: ['records.*'] })], 'records.read_unmasked', topic('a')).allowed).toBe(false);
    expect(
      ask([grant({ actions: ['records.read_unmasked'] })], 'records.read_unmasked', topic('a')).allowed,
    ).toBe(true);
    expect(ask([everything], 'gateway.roles.manage', { type: 'gateway', name: 'roles' }).allowed).toBe(false);
  });

  it('takes the least strict of several matching grants', () => {
    const decision = ask(
      [grant({ requires: 'approval' }), grant({ requires: 'confirm' })],
      'topics.read',
      topic('a'),
    );
    expect(decision.requires).toBe('confirm');
    expect(
      ask([grant({ maxRecords: 10 }), grant({ maxRecords: 50 })], 'topics.read', topic('a')).maxRecords,
    ).toBe(50);
  });

  it('names the grant that decided', () => {
    const decision = ask(
      [grant({ resources: ['topic:x'] }), grant({ resources: ['topic:a'] })],
      'topics.read',
      topic('a'),
    );
    expect(decision.matched).toMatchObject({ role: 'r', index: 1 });
  });
});

describe('operations on several resources', () => {
  const of = (allowed: boolean, requires: Requirement = 'none', extra: Partial<Decision> = {}): Decision => ({
    allowed,
    requires,
    breakGlass: false,
    reason: '',
    ...extra,
  });
  it('are as strict as their strictest part', () => {
    expect(combine([of(true), of(false), of(true)]).allowed).toBe(false);
    expect(combine([of(true, 'none'), of(true, 'approval'), of(true, 'confirm')]).requires).toBe('approval');
    expect(
      combine([of(true, 'none', { maxRecords: 50 }), of(true, 'none', { maxRecords: 5 })]).maxRecords,
    ).toBe(5);
  });
  it('allow emergency access only when every part that needs approval does', () => {
    expect(combine([of(true, 'approval', { breakGlass: true }), of(true, 'approval')]).breakGlass).toBe(
      false,
    );
    expect(combine([of(true, 'approval', { breakGlass: true }), of(true, 'none')]).breakGlass).toBe(true);
  });
});

it('offers an operation when any grant could allow it somewhere', () => {
  const roles = role(grant({ actions: ['topics.create'], resources: ['topic:dev.*'], clusters: ['dev'] }));
  expect(mayEver(roles, 'topics.create', ['dev'])).toBe(true);
  expect(mayEver(roles, 'topics.create', ['prod'])).toBe(false);
  expect(mayEver(role(grant({ effect: 'deny' })), 'topics.read', ['dev'])).toBe(false);
});

describe('an agent', () => {
  const question = { action: 'topics.delete' as const, cluster: 'dev', resource: topic('orders.created') };
  const all = role(grant({ actions: ['topics.*'] }));
  const some = role(grant({ actions: ['topics.*'], resources: ['topic:payments.*'] }));
  const careful = role(grant({ actions: ['topics.*'], requires: 'approval' }));

  it('never gets more than the person who answers for it', () => {
    expect(decideFor({ roles: all, ownerRoles: all }, question).allowed).toBe(true);
    expect(decideFor({ roles: all, ownerRoles: some }, question).allowed).toBe(false);
    expect(decideFor({ roles: some, ownerRoles: all }, question).allowed).toBe(false);
    expect(decideFor({ roles: all, ownerRoles: [] }, question).allowed).toBe(false);
    expect(mayEverFor({ roles: all, ownerRoles: [] }, 'topics.delete', ['dev'])).toBe(false);
  });
  it('needs the approval that its person would need', () => {
    expect(decideFor({ roles: all, ownerRoles: careful }, question).requires).toBe('approval');
  });
  it('can be narrowed further, and a deny of either side holds', () => {
    expect(decideFor({ roles: all, ownerRoles: all, narrowedTo: some[0] }, question).allowed).toBe(false);
    const never = role(
      grant({ actions: ['topics.*'] }),
      grant({ effect: 'deny', actions: ['topics.delete'] }),
    );
    expect(decideFor({ roles: all, ownerRoles: never }, question).allowed).toBe(false);
  });
});
