import {
  createCipheriv,
  createDecipheriv,
  createHash,
  createHmac,
  hkdfSync,
  randomBytes,
  scrypt,
  timingSafeEqual,
} from 'node:crypto';
import { existsSync, mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';

/** Keys derived from one installation secret, one per purpose, so that no key serves two uses. */
export class Keyring {
  readonly #root: Buffer;

  constructor(root: Buffer) {
    if (root.length < 32) throw new Error('The installation secret must be at least 32 bytes.');
    this.#root = root;
  }

  static load(secretFile: string | undefined, dataDir: string): Keyring {
    if (secretFile) return new Keyring(Buffer.from(readFileSync(secretFile, 'utf8').trim()));
    const path = join(dataDir, 'secret');
    if (!existsSync(path)) {
      mkdirSync(dataDir, { recursive: true, mode: 0o700 });
      writeFileSync(path, randomBytes(32).toString('base64url'), { mode: 0o600, flag: 'wx' });
    }
    return new Keyring(Buffer.from(readFileSync(path, 'utf8').trim()));
  }

  key(purpose: 'audit' | 'masking' | 'sealing' | 'cursor' | 'request-state'): Buffer {
    return Buffer.from(hkdfSync('sha256', this.#root, 'kafka-mcp', purpose, 32));
  }

  hmac(purpose: Parameters<Keyring['key']>[0], data: string): string {
    return createHmac('sha256', this.key(purpose)).update(data).digest('hex');
  }

  seal(plaintext: string, context: string): string {
    const iv = randomBytes(12);
    const cipher = createCipheriv('aes-256-gcm', this.key('sealing'), iv).setAAD(Buffer.from(context));
    return Buffer.concat([
      iv,
      cipher.update(plaintext, 'utf8'),
      cipher.final(),
      cipher.getAuthTag(),
    ]).toString('base64');
  }

  unseal(sealed: string, context: string): string {
    const data = Buffer.from(sealed, 'base64');
    const decipher = createDecipheriv('aes-256-gcm', this.key('sealing'), data.subarray(0, 12))
      .setAAD(Buffer.from(context))
      .setAuthTag(data.subarray(-16));
    return Buffer.concat([decipher.update(data.subarray(12, -16)), decipher.final()]).toString('utf8');
  }
}

export function randomToken(prefix = ''): string {
  return prefix + randomBytes(32).toString('base64url');
}

export function newId(prefix: string): string {
  return `${prefix}_${randomBytes(9).toString('base64url').replace(/[-_]/g, 'x')}`;
}

export function sha256(value: string): string {
  return createHash('sha256').update(value).digest('hex');
}

export function safeEqual(a: string, b: string): boolean {
  const left = createHash('sha256').update(a).digest();
  const right = createHash('sha256').update(b).digest();
  return timingSafeEqual(left, right);
}

const SCRYPT = { N: 2 ** 16, r: 8, p: 1, maxmem: 128 * 1024 * 1024 };

function deriveKey(password: string, salt: Buffer): Promise<Buffer> {
  return new Promise((resolve, reject) => {
    scrypt(password.normalize('NFKC'), salt, 32, SCRYPT, (error, key) =>
      error ? reject(error) : resolve(key),
    );
  });
}

export async function hashPassword(password: string): Promise<string> {
  const salt = randomBytes(16);
  return `scrypt$${salt.toString('base64')}$${(await deriveKey(password, salt)).toString('base64')}`;
}

export async function verifyPassword(password: string, stored: string | null): Promise<boolean> {
  // Spend the same time when the account does not exist, so that response time reveals nothing.
  const [, salt = 'AAAAAAAAAAAAAAAAAAAAAA==', expected = ''] = (stored ?? '').split('$');
  const actual = (await deriveKey(password, Buffer.from(salt, 'base64'))).toString('base64');
  return safeEqual(actual, expected) && stored !== null;
}
