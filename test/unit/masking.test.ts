import { describe, expect, it } from 'vitest';
import { DEFAULT_RULES, Masker, type MaskingRule } from '../../src/core/masking.ts';

const rule = (extra: Partial<MaskingRule>): MaskingRule => ({
  id: 'x',
  name: 'Rule',
  clusters: ['*'],
  topics: ['*'],
  mode: 'redact',
  enabled: true,
  ...extra,
});
const defaults = DEFAULT_RULES.map((r, i) => ({ ...r, id: String(i) }));
const hash = (value: string) => Buffer.from(value).toString('hex').padEnd(64, '0');
const mask = (
  value: unknown,
  rules = defaults,
  key: string | null = null,
  headers: Record<string, string> = {},
) =>
  new Masker(rules, 'dev', 'customers', hash).mask({
    key: key === null ? null : Buffer.from(key),
    value: Buffer.isBuffer(value)
      ? value
      : Buffer.from(typeof value === 'string' ? value : JSON.stringify(value)),
    headers: Object.entries(headers).map(([k, v]) => [Buffer.from(k), Buffer.from(v)]),
  });

const EMAIL = 'elif.yilmaz@example.com';

describe('detectors', () => {
  it.each([
    ['a plain field', { email: EMAIL }],
    ['free text', { note: `please write to ${EMAIL} today` }],
    ['a field name', { [EMAIL]: true }],
    ['a list', { to: [['x', EMAIL]] }],
    ['JSON inside a string', { payload: JSON.stringify({ deep: { mail: EMAIL } }) }],
    ['base64', { blob: Buffer.from(EMAIL).toString('base64') }],
    ['percent-encoding', { q: `mail=${encodeURIComponent(EMAIL)}` }],
    ['full-width characters', { mail: 'elif.yilmaz＠example．com' }],
    ['a value that is not JSON', `user ${EMAIL} signed in`],
  ])('find an email address in %s', (_name, value) => {
    const text = JSON.stringify(mask(value));
    expect(text).not.toContain('elif.yilmaz');
    expect(text).not.toContain(Buffer.from(EMAIL).toString('base64'));
  });

  it('find it in the key and in headers', () => {
    const masked = mask({ ok: 1 }, defaults, EMAIL, { 'x-user': EMAIL });
    expect(JSON.stringify(masked)).not.toContain(EMAIL);
    expect(masked.masked_by).toEqual(['Email addresses']);
  });

  it('give equal addresses equal hashes, so that counting still works', () => {
    const [a, b, c] = [EMAIL, ` ${EMAIL.toUpperCase()}`, 'other@example.com'].map(e =>
      (mask({ e }).value as any).data.e.trim(),
    );
    expect(a).toMatch(/^hash:[0-9a-f]{16}$/);
    expect(a).toBe(b);
    expect(a).not.toBe(c);
  });

  it('take a number for a card only when its checksum fits', () => {
    expect((mask({ card: '4242 4242 4242 4242' }).value as any).data.card).toBe('***4242');
    expect((mask({ order: '4242 4242 4242 4241' }).value as any).data.order).toBe('4242 4242 4242 4241');
  });

  it('leave ordinary data alone', () => {
    const value = { id: 'ord-1190', at: '2026-12-25T10:00:00.000Z', amount: 1234.5, n: 1766657000000 };
    const masked = mask(value);
    expect((masked.value as any).data).toEqual(value);
    expect(masked.masked_by).toEqual([]);
  });
});

describe('field rules', () => {
  const fields = (field: string, mode: MaskingRule['mode'] = 'redact') => [rule({ field, mode })];

  it.each([
    ['ssn', { ssn: '12345' }, { ssn: '[Rule]' }],
    ['*.ssn', { a: { ssn: '12345' }, ssn: 'kept' }, { a: { ssn: '[Rule]' }, ssn: 'kept' }],
    ['**.ssn', { a: { b: [{ ssn: '12345' }] } }, { a: { b: [{ ssn: '[Rule]' }] } }],
    ['address', { address: { city: 'Ankara' } }, { address: '[Rule]' }],
  ])('%s', (field, value, expected) => {
    expect((mask(value, fields(field)).value as any).data).toEqual(expected);
  });

  it('also remove copies of the value elsewhere in the record', () => {
    const masked = mask({ ssn: '987-65-4321', note: 'ssn is 987-65-4321' }, fields('ssn'), '987-65-4321');
    expect(JSON.stringify(masked)).not.toContain('987-65-4321');
  });

  it('withhold a value they cannot look into, instead of guessing', () => {
    expect(mask('ssn=987-65-4321', fields('ssn')).value.format).toBe('withheld');
    expect(mask('{"ssn": "987-65-43', fields('ssn')).value.format).toBe('withheld');
  });

  it('say which fields they protect, so that filters cannot probe them', () => {
    const masker = new Masker(fields('customer.email'), 'dev', 't', hash);
    expect(masker.protects('customer.email')?.name).toBe('Rule');
    expect(masker.protects('customer.name')).toBeUndefined();
  });
});

it('withholds binary records while any rule is active', () => {
  const bytes = Buffer.concat([Buffer.from([0, 0, 0, 0, 7]), Buffer.from([1, 2, 3, 250])]);
  expect(mask(bytes).value).toMatchObject({ format: 'withheld', bytes: 9 });
  expect(mask(bytes, []).value).toMatchObject({ format: 'binary', schema_id: 7 });
});

it('applies a rule only to its topics and clusters, and only while enabled', () => {
  const value = { email: EMAIL };
  for (const extra of [{ topics: ['other'] }, { clusters: ['prod'] }, { enabled: false }]) {
    expect((mask(value, [rule({ detector: 'email', ...extra })]).value as any).data).toEqual(value);
  }
});

describe('hostile records', () => {
  const many = (count: number, make: (i: number) => string) =>
    Array.from({ length: count }, (_, i) => make(i)).join(' ');
  it.each([
    ['one long word', 'a'.repeat(1_000_000)],
    ['many beginnings of an address', 'a@'.repeat(500_000)],
    ['an endless domain', `a@${'b.'.repeat(500_000)}`],
    ['many digits', '1 '.repeat(500_000)],
    ['many plus signs', '+'.repeat(1_000_000)],
    ['one address with an endless name', `${'a'.repeat(999_000)}@example.com`],
    ['something like many bank accounts', 'TR12'.repeat(250_000)],
    ['thousands of addresses', many(30_000, i => `user${i}@example.com`)],
  ])('do not keep the gateway busy: %s', (_name, text) => {
    const started = performance.now();
    mask({ text });
    expect(performance.now() - started).toBeLessThan(500);
  });

  it.each([
    ["'a@example.com'+'b@example.com'", 2],
    ['a@example.com_b@example.com', 2],
    ['a@b@example.com', 1],
    ['@example.com @ a@ a@b', 0],
    ['𝒶𝒷@example.com', 1],
    [`${'x'.repeat(100)}@example.com`, 1],
  ])('hide every address: %s', (text, count) => {
    const { data } = mask({ text }).value as { data: { text: string } };
    expect(data.text.match(/hash:|\[/g)?.length ?? 0).toBe(count);
    if (count > 0) expect(data.text).not.toMatch(/example|𝒶|x{5}/);
  });

  it('are withheld when they cannot be checked', () => {
    expect(mask({ text: many(600, i => `user${i}@example.com`) }).value.format).toBe('withheld');
    expect(mask(`${'['.repeat(100_000)}${']'.repeat(100_000)}`).value.format).toBe('withheld');
    expect(mask('x'.repeat(5_000_000)).value.format).toBe('withheld');
  });
});
