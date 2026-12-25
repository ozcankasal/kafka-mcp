import {
  type AuthInfo,
  OAuthError,
  OAuthErrorCode,
  type OAuthTokenVerifier,
} from '@modelcontextprotocol/server';
import { createRemoteJWKSet, type JWTPayload, type JWTVerifyGetKey, jwtVerify } from 'jose';
import { publicUrl } from '../config.ts';
import { type Caller, describeCaller, SCOPES } from '../core/pipeline.ts';
import { newId, sha256 } from '../core/secrets.ts';
import type { Gateway } from '../gateway.ts';

const invalid = (message: string): OAuthError => new OAuthError(OAuthErrorCode.InvalidToken, message);

/** Turns a bearer token into a caller with the permissions it has at this moment. */
export class Authenticator implements OAuthTokenVerifier {
  readonly resource: URL;
  readonly #gateway: Gateway;
  #keys: Promise<JWTVerifyGetKey> | undefined;

  constructor(gateway: Gateway) {
    this.#gateway = gateway;
    this.resource = new URL(`${publicUrl(gateway.config)}/mcp`);
  }

  async verifyAccessToken(token: string): Promise<AuthInfo> {
    return token.startsWith('kmcp_') ? this.#gatewayToken(token) : await this.#accessToken(token);
  }

  #gatewayToken(token: string): AuthInfo {
    const { directory } = this.#gateway;
    const found = directory.resolveToken(token);
    const access = found && directory.access(found.principalId);
    if (!access) throw invalid('This token is unknown, expired or revoked.');
    return this.#info(
      { ...access, via: 'mcp', credentialId: found.id },
      [...SCOPES],
      found.expiresAt / 1_000,
    );
  }

  async #accessToken(token: string): Promise<AuthInfo> {
    const { oidc } = this.#gateway.config.auth;
    if (!oidc) throw invalid('This token is unknown, expired or revoked.');
    let claims: JWTPayload;
    try {
      this.#keys ??= this.#signingKeys();
      const verified = await jwtVerify(token, await this.#keys, {
        issuer: oidc.issuer,
        // A token for any other service, even from the same issuer, is worth nothing here.
        audience: this.resource.href,
        algorithms: oidc.algorithms,
        requiredClaims: ['sub', 'exp'],
        clockTolerance: 30,
      });
      claims = verified.payload;
    } catch (error) {
      this.#gateway.log({ level: 'info', event: 'token_rejected', cause: (error as Error).message });
      throw invalid('The access token is not valid for this server.');
    }
    const caller = this.#externalCaller(claims);
    if (!caller) throw invalid('This account is disabled.');
    return this.#info(caller, caller.scopes ?? [], claims.exp!);
  }

  async #signingKeys(): Promise<JWTVerifyGetKey> {
    const { oidc } = this.#gateway.config.auth;
    try {
      const uri = oidc!.jwks_uri ?? (await discoverKeys(oidc!.issuer));
      return createRemoteJWKSet(new URL(uri), { timeoutDuration: 5_000 });
    } catch (error) {
      // Ask again for the next token instead of remembering the failure.
      this.#keys = undefined;
      throw error;
    }
  }

  #externalCaller(claims: JWTPayload): Caller | undefined {
    const { directory, config } = this.#gateway;
    const text = (name: string) => (typeof claims[name] === 'string' ? (claims[name] as string) : undefined);
    const person = directory.externalPrincipal(
      sha256(JSON.stringify([claims.iss, claims.sub])),
      text('name') ?? text('preferred_username') ?? text('email') ?? claims.sub!,
      text('email'),
    );
    const rolesClaim = config.auth.oidc?.roles_claim;
    if (rolesClaim) this.#syncRoles(person.id, claims[rolesClaim]);
    const access = directory.access(person.id);
    const scope = claims.scope ?? claims.scp;
    return (
      access && {
        ...access,
        via: 'mcp',
        credentialId: `oauth:${text('client_id') ?? text('azp') ?? 'unknown'}`,
        scopes: Array.isArray(scope) ? scope.map(String) : String(scope ?? '').split(' '),
      }
    );
  }

  /** The identity provider decides who has which role. The gateway decides what a role may do. */
  #syncRoles(id: string, claim: unknown): void {
    const { directory, audit } = this.#gateway;
    const named = new Set(Array.isArray(claim) ? claim.map(String) : String(claim ?? '').split(' '));
    const wanted = directory
      .roles()
      .map(r => r.name)
      .filter(name => named.has(name));
    const person = directory.principals().find(p => p.id === id)!;
    if (wanted.join() === person.roles.join()) return;
    directory.updatePrincipal(id, { roles: wanted });
    audit.append({
      kind: 'admin',
      operation: 'principal.sync_roles',
      decision: 'allowed',
      outcome: 'succeeded',
      requestId: newId('req'),
      body: {
        principal: { id, name: person.name, kind: person.kind },
        summary: `The identity provider changed the roles from [${person.roles.join(', ')}] to [${wanted.join(', ')}].`,
      },
    });
  }

  #info(caller: Caller, scopes: string[], expiresAt: number): AuthInfo {
    return {
      token: '',
      clientId: caller.credentialId,
      scopes,
      expiresAt: Math.floor(expiresAt),
      resource: this.resource,
      extra: { caller },
    };
  }
}

export const callerOf = (info: AuthInfo): Caller => info.extra!.caller as Caller;

async function discoverKeys(issuer: string): Promise<string> {
  const base = issuer.replace(/\/$/, '');
  for (const path of ['/.well-known/openid-configuration', '/.well-known/oauth-authorization-server']) {
    const response = await fetch(base + path, { redirect: 'error', signal: AbortSignal.timeout(5_000) });
    if (!response.ok) continue;
    const metadata = (await response.json()) as { issuer?: string; jwks_uri?: string };
    if (metadata.issuer !== issuer) throw new Error(`${base + path} names a different issuer.`);
    if (metadata.jwks_uri) return metadata.jwks_uri;
  }
  throw new Error(`No signing keys found for ${issuer}. Set auth.oidc.jwks_uri.`);
}

/** Slows down guessing, per address and per account. */
export class AttemptLimiter {
  readonly #limit: number;
  readonly #windowMs: number;
  readonly #failures = new Map<string, { count: number; until: number }>();

  constructor(limit: number, windowMs: number) {
    this.#limit = limit;
    this.#windowMs = windowMs;
  }

  /** Seconds to wait, or 0 when another attempt is allowed. */
  blocked(key: string, now = Date.now()): number {
    const entry = this.#failures.get(key);
    if (!entry || entry.until <= now) return 0;
    return entry.count >= this.#limit ? Math.ceil((entry.until - now) / 1_000) : 0;
  }

  failed(key: string, now = Date.now()): void {
    if (this.#failures.size > 10_000) {
      for (const [k, v] of this.#failures) if (v.until <= now) this.#failures.delete(k);
    }
    const entry = this.#failures.get(key);
    const count = entry && entry.until > now ? entry.count + 1 : 1;
    this.#failures.set(key, { count, until: now + this.#windowMs });
  }

  succeeded(key: string): void {
    this.#failures.delete(key);
  }
}

export function auditSignIn(
  gateway: Gateway,
  caller: Caller | undefined,
  name: string,
  problem?: string,
): void {
  gateway.audit.append({
    kind: 'auth',
    operation: 'console.sign_in',
    decision: problem ? 'refused' : 'allowed',
    outcome: problem ? undefined : 'succeeded',
    requestId: newId('req'),
    body: caller
      ? describeCaller(caller)
      : { via: 'console', reason: problem, input: { name: name.slice(0, 80) } },
  });
}
