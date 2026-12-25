#!/usr/bin/env node
import { existsSync, readFileSync } from 'node:fs';
import { createServer } from 'node:https';
import { resolve } from 'node:path';
import { parseArgs } from 'node:util';
import { serve } from '@hono/node-server';
import { loadConfig, publicUrl } from './config.ts';
import { createGateway, type Log } from './gateway.ts';
import { createApp } from './http/app.ts';
import { bridge } from './mcp/bridge.ts';
import { VERSION } from './mcp/server.ts';

const USAGE = `kafka-mcp ${VERSION}

Usage
  kafka-mcp serve  [--config kafka-mcp.yaml]           Run the gateway and its console
  kafka-mcp stdio  [--url http://localhost:8700/mcp]   Connect a client that can only start programs
                                                       Reads the token from KAFKA_MCP_TOKEN
  kafka-mcp invite [--config kafka-mcp.yaml] [name]    New sign-in link, while the gateway is stopped
  kafka-mcp check  [--config kafka-mcp.yaml]           Validate the configuration and exit
`;

const { values, positionals } = parseArgs({
  allowPositionals: true,
  options: {
    config: { type: 'string', short: 'c', default: process.env.KAFKA_MCP_CONFIG ?? 'kafka-mcp.yaml' },
    url: { type: 'string', default: process.env.KAFKA_MCP_URL ?? 'http://localhost:8700/mcp' },
    help: { type: 'boolean', short: 'h' },
    version: { type: 'boolean', short: 'v' },
  },
});

/** One JSON object per line, on standard error, so that standard output stays free for MCP. */
const log: Log = event => {
  process.stderr.write(`${JSON.stringify({ time: new Date().toISOString(), ...event })}\n`);
};

function invite(gateway: ReturnType<typeof createGateway>, principalId: string, name: string): void {
  const { code } = gateway.directory.createInvite(principalId);
  process.stderr.write(
    `\n  Sign in as ${name}, once, within 24 hours:\n  ${publicUrl(gateway.config)}/welcome#${code}\n\n`,
  );
}

async function run(command: string | undefined): Promise<void> {
  if (values.version) return void process.stdout.write(`${VERSION}\n`);
  if (values.help || !command) return void process.stdout.write(USAGE);

  if (command === 'stdio') {
    const token = process.env.KAFKA_MCP_TOKEN;
    if (!token) throw new Error('Set KAFKA_MCP_TOKEN to a token from the console.');
    return await bridge({
      url: values.url,
      token,
      input: process.stdin,
      output: process.stdout,
      onProblem: message => log({ level: 'error', event: 'bridge', message }),
    });
  }

  const config = loadConfig(values.config);
  if (command === 'check') {
    return void process.stdout.write(
      `${resolve(values.config)} is valid: ${config.clusters.map(c => c.id).join(', ')}\n`,
    );
  }

  if (command === 'invite') {
    const gateway = createGateway(config, log);
    gateway.directory.seed();
    const name = positionals[1] ?? 'admin';
    const person = gateway.directory.principals().find(p => p.kind === 'human' && p.name === name);
    if (person) invite(gateway, person.id, person.name);
    await gateway.close();
    if (!person) throw new Error(`There is nobody called "${name}".`);
    return;
  }

  if (command !== 'serve') throw new Error(`Unknown command "${command}".\n\n${USAGE}`);
  const gateway = createGateway(config, log);
  gateway.directory.seed();
  const built = resolve(import.meta.dirname, '../console/dist');
  const { fetch, mcp } = createApp(gateway, existsSync(built) ? built : undefined);
  const { host, port, tls } = config.server;
  const server = serve(
    {
      fetch,
      hostname: host,
      port,
      ...(tls
        ? {
            createServer,
            serverOptions: {
              cert: readFileSync(tls.cert_file),
              key: readFileSync(tls.key_file),
              minVersion: 'TLSv1.2' as const,
            },
          }
        : {}),
    },
    () => {
      log({
        level: 'info',
        event: 'listening',
        url: publicUrl(config),
        clusters: config.clusters.map(c => c.id),
      });
      // Printed at every start until somebody used it. Otherwise a new container would lose the only way in.
      const first = gateway.directory.unclaimed();
      if (first) invite(gateway, first.id, first.name);
    },
  );

  let stopping = false;
  const stop = (signal: string) => {
    if (stopping) return;
    stopping = true;
    log({ level: 'info', event: 'stopping', signal });
    void mcp.close();
    // Running requests get a moment to finish. Open event streams are cut.
    const force = setTimeout(() => 'closeAllConnections' in server && server.closeAllConnections(), 5_000);
    server.close(() => {
      clearTimeout(force);
      void gateway.close().then(() => process.exit(0));
    });
    if ('closeIdleConnections' in server) server.closeIdleConnections();
  };
  process.on('SIGTERM', stop);
  process.on('SIGINT', stop);
}

run(positionals[0]).catch((error: Error) => {
  process.stderr.write(`${error.message}\n`);
  process.exit(1);
});
