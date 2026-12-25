import { execFileSync, spawn } from 'node:child_process';
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { createInterface } from 'node:readline';
import { type BrowserContext, chromium, type Page } from '@playwright/test';
import { allow, testGateway } from '../test/support/harness.ts';

/**
 * Takes the pictures of the README from a running gateway with a real cluster behind it.
 * Needs Chrome, ffmpeg and the cluster of compose.yaml: npm run docs:pictures
 */
const root = resolve(import.meta.dirname, '..');
const images = join(root, 'docs/images');
const work = mkdtempSync(join(tmpdir(), 'kafka-mcp-pictures-'));
mkdirSync(images, { recursive: true });

type Who = 'aylin' | 'deniz' | 'mert';
interface Running {
  url: string;
  links: Record<Who, string>;
  id: Record<Who | 'bot', string>;
}
const child = spawn(process.execPath, ['test/support/demo.ts', '--port', '8799', '--traffic'], {
  cwd: root,
  stdio: ['ignore', 'pipe', 'inherit'],
});
const running = await new Promise<Running>(done => {
  createInterface({ input: child.stdout }).once('line', line => done(JSON.parse(line)));
});
const browser = await chromium.launch({ channel: 'chrome' });
const states = new Map<Who, Awaited<ReturnType<BrowserContext['storageState']>>>();

async function open(who: Who, colorScheme: 'light' | 'dark', size: [number, number], scale: number) {
  const state = states.get(who);
  const context = await browser.newContext({
    baseURL: running.url,
    colorScheme,
    viewport: { width: size[0], height: size[1] },
    deviceScaleFactor: scale,
    ...(state ? { storageState: state } : {}),
  });
  const page = await context.newPage();
  if (!state) {
    await page.goto(running.links[who]);
    await page.getByLabel('Password', { exact: true }).fill('correct horse battery');
    await page.getByLabel('The same password again').fill('correct horse battery');
    await page.getByRole('button', { name: 'Save and sign in' }).click();
    await page.getByRole('heading', { name: 'Overview' }).waitFor();
    states.set(who, await context.storageState());
  } else await page.goto('/');
  return page;
}

const api = (page: Page, method: string, path: string, body?: object) =>
  page.evaluate(
    async ([m, p, b]) => {
      const session = (await (await fetch('/api/session')).json()) as { csrf: string };
      const response = await fetch(`/api${p}`, {
        method: m as string,
        headers: { 'content-type': 'application/json', 'x-csrf-token': session.csrf },
        ...(b ? { body: JSON.stringify(b) } : {}),
      });
      if (!response.ok) throw new Error(`${m} ${p}: ${response.status} ${await response.text()}`);
      return await response.json().catch(() => undefined);
    },
    [method, path, body] as const,
  );

const settle = (page: Page) => page.waitForLoadState('networkidle').then(() => page.waitForTimeout(500));
const ffmpeg = (...args: string[]) => execFileSync('ffmpeg', ['-v', 'error', '-y', ...args]);

/** Few colours, so a palette makes the files several times smaller without a visible difference. */
const palette = (from: string, to: string) =>
  ffmpeg(
    '-i',
    from,
    '-vf',
    'split[a][b];[a]palettegen=stats_mode=single[p];[b][p]paletteuse=dither=none',
    to,
  );

async function pictures(): Promise<void> {
  const views: [name: string, who: Who, path: (page: Page) => Promise<void>][] = [
    [
      'approval',
      'aylin',
      async page => {
        await page.goto('/approvals');
        await page.getByRole('link', { name: 'Change 1 setting of orders.created' }).click();
        await page.getByRole('article').waitFor();
      },
    ],
    ['overview', 'aylin', async page => void (await page.goto('/'))],
    [
      'role',
      'aylin',
      async page => {
        await page.goto('/roles/orders-developer');
        await page.getByRole('button', { name: 'Change rule 1' }).click();
        await page.getByLabel('Read records, after masking').uncheck();
        await page.getByRole('button', { name: 'Done' }).click();
        await page.getByRole('button', { name: 'See the effect' }).click();
        await page.getByRole('heading', { name: /would have ended differently$/ }).waitFor();
      },
    ],
    ['audit', 'aylin', async page => void (await page.goto('/audit'))],
    ['protection', 'aylin', async page => void (await page.goto('/protection'))],
  ];
  const take = async (scheme: 'light' | 'dark') => {
    for (const [name, who, go] of views) {
      const page = await open(who, scheme, [1280, 800], 2);
      await go(page);
      await settle(page);
      const shot = join(work, `${scheme}.png`);
      await page.screenshot({ path: shot });
      palette(shot, join(images, `${name}-${scheme}.png`));
      await page.context().close();
    }
  };
  // Signs in once, then takes both sets at the same time.
  await (await open('aylin', 'light', [1280, 800], 1)).context().close();
  await Promise.all([take('light'), take('dark')]);
}

/** A short film: somebody asks, somebody else approves, and the change runs. */
async function film(): Promise<void> {
  const topic = 'orders.returns';
  const question = `Keep ${topic} for 3 days`;
  const size: [number, number] = [1280, 760];
  const frames: string[] = [];
  const shoot = async (page: Page, seconds: number) => {
    const file = join(work, `frame-${String(frames.length / 2).padStart(3, '0')}.png`);
    await page.screenshot({ path: file });
    frames.push(`file '${file}'`, `duration ${seconds}`);
  };
  const aylin = await open('aylin', 'light', size, 1);
  await api(aylin, 'PUT', '/roles/retention', {
    description: 'May ask for another retention.',
    grants: [
      {
        effect: 'allow',
        actions: ['topics.configs.alter'],
        clusters: ['*'],
        resources: ['topic:orders.*'],
        requires: 'approval',
      },
    ],
  });
  await api(aylin, 'PATCH', `/principals/${running.id.deniz}`, { roles: ['on-call', 'retention'] });
  // The topic of the film comes and goes through a gateway of its own.
  const stage = testGateway();
  const admin = stage.caller('Admin', [allow(['*'])]);
  await stage.approved(admin, 'kafka_create_topic', {
    topic,
    partitions: 6,
    replication: 3,
    settings: { 'retention.ms': '604800000' },
  });
  try {
    const deniz = await open('deniz', 'light', size, 1);
    await deniz.goto('/assistant');
    await settle(deniz);
    await shoot(deniz, 1.2);
    const box = deniz.getByLabel('Your question');
    for (let i = 4; i < question.length + 4; i += 4) {
      await box.fill(question.slice(0, i));
      await shoot(deniz, 0.14);
    }
    const send = async (answer: RegExp) => {
      await box.fill(question);
      await box.press('Enter');
      await deniz.locator('.answer').last().getByText(answer).waitFor();
      await settle(deniz);
    };
    await send(/Nothing has changed yet/);
    await shoot(deniz, 5);

    await aylin.goto('/approvals');
    await settle(aylin);
    await shoot(aylin, 1.6);
    await aylin.getByRole('link', { name: `Change 1 setting of ${topic}` }).click();
    await aylin.getByRole('article').waitFor();
    await settle(aylin);
    await shoot(aylin, 4.5);
    await aylin.getByRole('button', { name: 'Approve one run' }).click();
    await aylin.getByText('Approved, has not run yet').waitFor();
    await shoot(aylin, 2);

    await send(/read it back/);
    await shoot(deniz, 4);
  } finally {
    await stage.approved(admin, 'kafka_delete_topic', { topic });
    await stage.close();
  }
  writeFileSync(join(work, 'film.txt'), `${frames.join('\n')}\n${frames.at(-2)}\n`);
  ffmpeg(
    ...['-f', 'concat', '-safe', '0', '-i', join(work, 'film.txt')],
    ...[
      '-vf',
      'fps=10,split[a][b];[a]palettegen=max_colors=96[p];[b][p]paletteuse=dither=none:diff_mode=rectangle',
    ],
    join(images, 'approval.gif'),
  );
}

try {
  await pictures();
  await film();
} finally {
  await browser.close();
  child.kill('SIGTERM');
  rmSync(work, { recursive: true, force: true });
}
