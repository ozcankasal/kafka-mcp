import { writeFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import type { Caller } from '../../src/core/pipeline.ts';
import { operations } from '../../src/ops/registry.ts';
import { shorten } from '../../tools/reference.ts';
import { allow, type TestGateway, testGateway } from '../support/harness.ts';
import { NOT_IN_A_HEALTHY_CLUSTER, type Scene, setTheScene } from '../support/scene.ts';

/**
 * Every example in the reference is sent to a real cluster, changes as a dry run.
 * `npm run docs` also keeps the answers, which the reference shows.
 */
let gateway: TestGateway;
let admin: Caller;
let scene: Scene;
const answers: Record<string, unknown> = {};

beforeAll(async () => {
  gateway = testGateway();
  admin = gateway.caller('Admin', [allow(['*']), allow(['gateway.*'], ['gateway:*'])]);
  scene = await setTheScene(gateway, admin);
}, 60_000);
afterAll(async () => {
  await scene?.close();
  await gateway.close();
  if (process.env.RECORD_ANSWERS) {
    const sorted = Object.fromEntries([...operations.keys()].map(name => [name, answers[name]]));
    const file = resolve(import.meta.dirname, '../../tools/answers.json');
    writeFileSync(file, `${JSON.stringify(sorted, null, 2)}\n`);
  }
}, 60_000);

describe('the example of', () => {
  const runnable = [...operations.values()].filter(op => !(op.name in NOT_IN_A_HEALTHY_CLUSTER));
  it.each(runnable.map(op => [op.name, op] as const))('%s works', async (name, op) => {
    const input = scene.input(name, op.example as object);
    const answer = await gateway.ok(admin, name, op.kind === 'write' ? { ...input, dry_run: true } : input);
    if (op.kind === 'write') expect(answer.status).toBe('dry_run');
    answers[name] = shorten(answer);
  });
});
