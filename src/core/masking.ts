import { matchesPattern } from './policy.ts';

export const DETECTORS = ['email', 'card', 'iban', 'phone'] as const;
export type Detector = (typeof DETECTORS)[number];
export type MaskMode = 'redact' | 'hash' | 'partial';

export interface MaskingRule {
  id: string;
  name: string;
  clusters: string[];
  topics: string[];
  /** Dotted path in a JSON value. `*` matches one level, `**` any depth. Exclusive with detector. */
  field?: string | undefined;
  detector?: Detector | undefined;
  mode: MaskMode;
  enabled: boolean;
}

export type Decoded =
  | { format: 'null' }
  | { format: 'json'; data: unknown }
  | { format: 'text'; data: string }
  | { format: 'binary'; bytes: number; schema_id?: number };

export type MaskedPart = Decoded | { format: 'withheld'; bytes: number; reason: string };

export interface RawRecord {
  key: Buffer | null;
  value: Buffer | null;
  headers: [Buffer | null, Buffer | null][];
}

export interface MaskedRecord {
  key: MaskedPart;
  value: MaskedPart;
  headers: Record<string, string>;
  masked_by: string[];
}

const utf8 = new TextDecoder('utf-8', { fatal: true });

// A NUL or another control character means the bytes are not text a person wrote.
// biome-ignore lint/suspicious/noControlCharactersInRegex: control characters are what this looks for
const CONTROL = /[\u0000-\u0008\u000b\u000c\u000e-\u001f]/;

function toText(bytes: Buffer): string | undefined {
  try {
    const text = utf8.decode(bytes);
    return CONTROL.test(text) ? undefined : text;
  } catch {
    return undefined;
  }
}

export function decode(bytes: Buffer | null): Decoded {
  if (bytes === null) return { format: 'null' };
  const text = toText(bytes);
  if (text === undefined) {
    const decoded: Decoded = { format: 'binary', bytes: bytes.length };
    // Confluent wire format: a zero byte followed by the schema id.
    if (bytes.length > 5 && bytes[0] === 0) decoded.schema_id = bytes.readUInt32BE(1);
    return decoded;
  }
  if (/^\s*[[{]/.test(text)) {
    try {
      return { format: 'json', data: JSON.parse(text) };
    } catch {
      // Not JSON after all, for example a truncated document. Treated as text below.
    }
  }
  return { format: 'text', data: text };
}

// Records come from strangers, so every repetition here has an upper bound. Without one, a long
// run of letters keeps the whole gateway busy.
const PATTERNS: Record<Exclude<Detector, 'email'>, RegExp> = {
  card: /(?<![\d.])\d(?:[ -]?\d){12,18}(?![\d.])/g,
  iban: /\b[A-Z]{2}\d{2}(?: ?[A-Z0-9]{4}){2,7}(?: ?[A-Z0-9]{1,4})?\b/gi,
  phone: /(?<![\w.])(?:\+|00)\d(?:[ ().-]{0,2}\d){7,14}(?!\w)/g,
};

const BEFORE_AT = /[\p{L}\p{N}._%+'-]/u;
const AFTER_AT = /[\p{L}\p{N}-]{1,63}(?:\.[\p{L}\p{N}-]{1,63}){1,10}/uy;

/**
 * Replaces email addresses, looking to both sides of every @. A pattern for the whole address
 * would try every letter of a long text as its beginning.
 */
function replaceEmails(text: string, replacement: (address: string) => string): string {
  let result = '';
  let done = 0;
  for (let at = text.indexOf('@'); at !== -1; at = text.indexOf('@', Math.max(at + 1, done))) {
    AFTER_AT.lastIndex = at + 1;
    const domain = AFTER_AT.exec(text);
    if (!domain) continue;
    let start = at;
    while (start > done) {
      const isPair = start - done > 1 && (text.charCodeAt(start - 1) & 0xfc00) === 0xdc00;
      const previous = isPair ? start - 2 : start - 1;
      if (!BEFORE_AT.test(text.slice(previous, start))) break;
      start = previous;
    }
    if (start === at) continue;
    const end = at + 1 + domain[0].length;
    result += text.slice(done, start) + replacement(text.slice(start, end));
    done = end;
  }
  return result + text.slice(done);
}

function luhn(digits: string): boolean {
  let sum = 0;
  for (let i = 0; i < digits.length; i++) {
    let digit = Number(digits[digits.length - 1 - i]);
    if (i % 2 === 1) digit = digit * 2 > 9 ? digit * 2 - 9 : digit * 2;
    sum += digit;
  }
  return sum % 10 === 0;
}

function validIban(value: string): boolean {
  const compact = value.replaceAll(' ', '').toUpperCase();
  if (compact.length < 15 || compact.length > 34) return false;
  let remainder = 0;
  for (const char of compact.slice(4) + compact.slice(0, 4)) {
    const code = /\d/.test(char) ? char : String(char.charCodeAt(0) - 55);
    for (const digit of code) remainder = (remainder * 10 + Number(digit)) % 97;
  }
  return remainder === 1;
}

const CONFIRM: Partial<Record<Detector, (match: string) => boolean>> = {
  card: match => luhn(match.replace(/\D/g, '')),
  iban: validIban,
};

function replaceFound(detector: Detector, text: string, replacement: (match: string) => string): string {
  if (detector === 'email') return replaceEmails(text, replacement);
  return text.replace(PATTERNS[detector], match =>
    CONFIRM[detector]?.(match) === false ? match : replacement(match),
  );
}

function pathMatcher(field: string): RegExp {
  const source = field
    .split('.')
    .map(part => (part === '**' ? '(?:[^.]+\\.)*' : `${part.split('*').map(RegExp.escape).join('[^.]*')}\\.`))
    .join('');
  return new RegExp(`^${source}$`, 'i');
}

/** Masks records of one topic. Everything a caller sees of a record comes out of here. */
export class Masker {
  readonly #fields: { rule: MaskingRule; path: RegExp }[] = [];
  readonly #detectors: { rule: MaskingRule; detector: Detector }[] = [];
  readonly #hash: (value: string) => string;

  constructor(rules: MaskingRule[], cluster: string, topic: string, hash: (value: string) => string) {
    this.#hash = hash;
    for (const rule of rules) {
      const applies =
        rule.enabled &&
        rule.clusters.some(c => matchesPattern(c, cluster)) &&
        rule.topics.some(t => t === '*' || matchesPattern(t, topic));
      if (!applies) continue;
      if (rule.field) this.#fields.push({ rule, path: pathMatcher(rule.field) });
      if (rule.detector) this.#detectors.push({ rule, detector: rule.detector });
    }
  }

  get active(): boolean {
    return this.#fields.length + this.#detectors.length > 0;
  }

  /** The rule that protects a field, if any. Filtering on such a field would leak its value. */
  protects(field: string): MaskingRule | undefined {
    return this.#fields.find(({ path }) => path.test(`${field}.`))?.rule;
  }

  mask(record: RawRecord): MaskedRecord {
    const seen = new Seen();
    const value = this.#guarded(record.value, seen);
    const key = this.#part(record.key, seen, false);
    const headers = Object.fromEntries(
      record.headers.map(([name, content]) => {
        const text = content === null ? '' : toText(content);
        return [
          this.#text(name === null ? '' : (toText(name) ?? '(binary)'), seen),
          text === undefined ? this.#undecodable(content!.length) : this.#text(text, seen),
        ];
      }),
    );
    // A value masked in one place must not survive in another, such as an email used as the key.
    return {
      key: seen.scrubPart(key),
      value: seen.scrubPart(value),
      headers: seen.scrub(headers) as Record<string, string>,
      masked_by: [...seen.rules],
    };
  }

  /** Withholds values that would take too much time or memory to check. */
  #guarded(bytes: Buffer | null, seen: Seen): MaskedPart {
    if (!this.active || bytes === null) return this.#part(bytes, seen, true);
    const withheld = (reason: string): MaskedPart => ({ format: 'withheld', bytes: bytes.length, reason });
    if (bytes.length > MAX_CHECKED) return withheld('This value is too large to check for personal data.');
    try {
      const part = this.#part(bytes, seen, true);
      return seen.tooMany
        ? withheld('This value holds too much personal data to mask it piece by piece.')
        : part;
    } catch (error) {
      if (error instanceof RangeError) return withheld('This value is nested too deeply to check it.');
      throw error;
    }
  }

  #undecodable(bytes: number): string {
    return this.active ? `(${bytes} bytes withheld)` : `(${bytes} bytes)`;
  }

  #part(bytes: Buffer | null, seen: Seen, isValue: boolean): MaskedPart {
    const decoded = decode(bytes);
    if (decoded.format === 'null') return decoded;
    if (decoded.format === 'json') return { format: 'json', data: this.#walk(decoded.data, '', seen) };
    const fieldRule = isValue ? this.#fields[0]?.rule : undefined;
    if (fieldRule) {
      seen.rules.add(fieldRule.name);
      return {
        format: 'withheld',
        bytes: bytes!.length,
        reason: `"${fieldRule.name}" protects a field of this topic, and this record is not readable JSON.`,
      };
    }
    if (decoded.format === 'binary') {
      if (!this.active) return decoded;
      const schema = decoded.schema_id === undefined ? '' : ` It refers to schema ${decoded.schema_id}.`;
      return {
        format: 'withheld',
        bytes: decoded.bytes,
        reason: `Binary content cannot be checked for personal data.${schema}`,
      };
    }
    return { format: 'text', data: this.#text(decoded.data, seen) };
  }

  #walk(node: unknown, path: string, seen: Seen): unknown {
    if (path) {
      const hit = this.#fields.find(f => f.path.test(path));
      if (hit) {
        if (node === null) return null;
        seen.add(hit.rule, node);
        return this.#replace(hit.rule, typeof node === 'string' ? node : JSON.stringify(node));
      }
    }
    if (Array.isArray(node)) return node.map((item, index) => this.#walk(item, `${path}${index}.`, seen));
    if (node && typeof node === 'object') {
      return Object.fromEntries(
        Object.entries(node).map(([name, child]) => [
          this.#text(name, seen),
          this.#walk(child, `${path}${name.replaceAll('.', '_')}.`, seen),
        ]),
      );
    }
    if (typeof node === 'string') return this.#string(node, path, seen);
    if (typeof node === 'number') {
      const text = String(node);
      const masked = this.#text(text, seen);
      return masked === text ? node : masked;
    }
    return node;
  }

  #string(value: string, path: string, seen: Seen): unknown {
    if (/^\s*[[{]/.test(value)) {
      try {
        // JSON inside a string: rules apply to what it contains.
        return JSON.stringify(this.#walk(JSON.parse(value), path, seen));
      } catch {
        // Plain text that happens to start with a bracket.
      }
    }
    return this.#text(value, seen);
  }

  #text(value: string, seen: Seen): string {
    if (this.#detectors.length === 0 || value.length < 5) return value;
    let result = value;
    for (const { rule, detector } of this.#detectors) {
      result = replaceFound(detector, result, match => {
        seen.add(rule, match);
        return this.#replace(rule, match, detector);
      });
    }
    if (result !== value) return result;
    const hidden = this.#hiddenIn(value);
    if (!hidden) return value;
    seen.add(hidden, value);
    return this.#replace(hidden, value);
  }

  /** Personal data written with look-alike characters or wrapped in an encoding. */
  #hiddenIn(value: string): MaskingRule | undefined {
    const candidates: string[] = [];
    const normalized = value.normalize('NFKC');
    if (normalized !== value) candidates.push(normalized);
    if (value.length >= 8 && /^[A-Za-z0-9+/_-]+={0,2}$/.test(value)) {
      const text = toText(Buffer.from(value, 'base64'));
      if (text) candidates.push(text);
    }
    if (/%[0-9a-f]{2}/i.test(value)) {
      try {
        candidates.push(decodeURIComponent(value));
      } catch {
        // Not percent-encoding.
      }
    }
    for (const candidate of candidates) {
      for (const { rule, detector } of this.#detectors) {
        let found = false;
        replaceFound(detector, candidate, match => {
          found = true;
          return match;
        });
        if (found) return rule;
      }
    }
    return undefined;
  }

  #replace(rule: MaskingRule, original: string, detector?: Detector): string {
    if (rule.mode === 'hash') return `hash:${this.#hash(original.trim().toLowerCase()).slice(0, 16)}`;
    if (rule.mode === 'partial') {
      if (detector === 'email') return `***@${original.slice(original.lastIndexOf('@') + 1)}`;
      const compact = original.replace(/\s/g, '');
      if (compact.length >= 10) return `***${compact.slice(-4)}`;
    }
    return `[${rule.name}]`;
  }
}

const MAX_CHECKED = 4 * 1_048_576;
const MAX_DISTINCT = 500;

/** What has been masked in a record so far, to remove copies of it elsewhere in the same record. */
class Seen {
  readonly rules = new Set<string>();
  readonly #values = new Set<string>();

  add(rule: MaskingRule, value: unknown): void {
    this.rules.add(rule.name);
    const text = typeof value === 'string' ? value : JSON.stringify(value);
    // Very short values, such as "1" or "true", would hit unrelated content.
    if (text.length >= 5 && this.#values.size <= MAX_DISTINCT) this.#values.add(text);
  }

  get tooMany(): boolean {
    return this.#values.size > MAX_DISTINCT;
  }

  scrubPart(part: MaskedPart): MaskedPart {
    return part.format === 'json' || part.format === 'text'
      ? ({ ...part, data: this.scrub(part.data) } as MaskedPart)
      : part;
  }

  scrub(node: unknown): unknown {
    if (this.#values.size === 0) return node;
    if (typeof node === 'string') {
      let text = node;
      for (const value of this.#values) text = text.replaceAll(value, '[masked]');
      return text;
    }
    if (typeof node === 'number') return this.#values.has(String(node)) ? '[masked]' : node;
    if (Array.isArray(node)) return node.map(n => this.scrub(n));
    if (node && typeof node === 'object') {
      return Object.fromEntries(Object.entries(node).map(([k, v]) => [this.scrub(k), this.scrub(v)]));
    }
    return node;
  }
}

export const DEFAULT_RULES: Omit<MaskingRule, 'id'>[] = [
  { name: 'Email addresses', clusters: ['*'], topics: ['*'], detector: 'email', mode: 'hash', enabled: true },
  { name: 'Payment cards', clusters: ['*'], topics: ['*'], detector: 'card', mode: 'partial', enabled: true },
  { name: 'Bank accounts', clusters: ['*'], topics: ['*'], detector: 'iban', mode: 'partial', enabled: true },
  { name: 'Phone numbers', clusters: ['*'], topics: ['*'], detector: 'phone', mode: 'redact', enabled: true },
];
