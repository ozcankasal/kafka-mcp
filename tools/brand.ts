import { readFileSync } from 'node:fs';
import { join, resolve } from 'node:path';
import { chromium } from '@playwright/test';

/**
 * Draws the banner of the README and the social preview of the repository, in the type and the
 * colours of the console. Needs Chrome, but no cluster: npm run docs:brand
 */
const root = resolve(import.meta.dirname, '..');
const font = readFileSync(
  join(
    root,
    'node_modules/@fontsource-variable/atkinson-hyperlegible-next/files/atkinson-hyperlegible-next-latin-wght-normal.woff2',
  ),
).toString('base64');
const mark = readFileSync(join(root, 'console/public/favicon.svg'), 'utf8');

const schemes = {
  light: {
    paper: '#f8faf5',
    band: '#e2eddd',
    rule: '#b4c5b0',
    ink: '#17201a',
    muted: '#4f5e53',
    refused: '#b3261e',
  },
  dark: {
    paper: '#101511',
    band: '#19231c',
    rule: '#3a4a3f',
    ink: '#e3ebe1',
    muted: '#9dad9f',
    refused: '#f4665a',
  },
};

/** The live strip of the console: a tick for a call, a slash for a refusal, a dot for one that waits. */
function strip(width: number, height: number, c: (typeof schemes)['light']): string {
  const calls = '||||||||||||x|||||||o||||||||||||||x||||o|||||||||||||||||||||x|||||||||o||||||||||';
  const step = width / calls.length;
  const middle = height / 2;
  const marks = [...calls].map((call, i) => {
    const x = (i + 0.5) * step;
    if (call === 'o') return `<circle cx="${x}" cy="${middle}" r="5.5" fill="#f0ae1e"/>`;
    if (call === 'x')
      return `<path d="M${x} 0V${height}M${x - 7} ${middle + 6}L${x + 7} ${middle - 6}" stroke="${c.refused}" stroke-width="3.5"/>`;
    return `<path d="M${x} ${middle - 11}v22" stroke="${c.ink}" stroke-width="2.5"/>`;
  });
  return `<svg width="${width}" height="${height}">${marks.join('')}</svg>`;
}

const page = (width: number, height: number, scale: number, c: (typeof schemes)['light']) => `<!doctype html>
<style>
  @font-face { font-family: A; src: url(data:font/woff2;base64,${font}); font-weight: 200 800; }
  body { margin: 0; width: ${width}px; height: ${height}px; background: ${c.paper}; color: ${c.ink};
    font-family: A; display: flex; flex-direction: column; }
  main { flex: 1; display: flex; flex-direction: column; justify-content: center; padding: 0 ${56 * scale}px; }
  h1 { margin: 0; display: flex; align-items: center; gap: ${20 * scale}px; font-size: ${60 * scale}px;
    line-height: 1.1; font-weight: 700; letter-spacing: -0.02em; }
  h1 svg { width: ${60 * scale}px; height: ${60 * scale}px; }
  p { margin: ${18 * scale}px 0 0; font-size: ${27 * scale}px; line-height: 1.35; color: ${c.muted}; }
  footer { height: 56px; background: ${c.band}; border-top: 2px solid ${c.rule}; }
</style>
<main><h1>${mark}Kafka MCP</h1><p>Let AI agents work with Apache Kafka, without handing them the keys.</p></main>
<footer>${strip(width, 56, c)}</footer>`;

const browser = await chromium.launch({ channel: 'chrome' });
const draw = async (name: string, width: number, height: number, scale: number, scheme: 'light' | 'dark') => {
  const tab = await browser.newPage({
    viewport: { width, height },
    deviceScaleFactor: name === 'social-preview' ? 1 : 2,
  });
  await tab.setContent(page(width, height, scale, schemes[scheme]));
  await tab.evaluate('document.fonts.ready');
  await tab.screenshot({ path: join(root, 'docs/images', `${name}.png`) });
};
await Promise.all([
  draw('banner-light', 1280, 280, 1, 'light'),
  draw('banner-dark', 1280, 280, 1, 'dark'),
  // The size that GitHub asks for under Settings, Social preview.
  draw('social-preview', 1280, 640, 1.35, 'light'),
]);
await browser.close();
