import { createInterface } from 'node:readline';
import type { Readable, Writable } from 'node:stream';

interface Message {
  id?: string | number;
  method?: string;
  params?: { name?: unknown; uri?: unknown; _meta?: Record<string, unknown> };
  result?: { protocolVersion?: string };
}

/**
 * Connects an MCP client that can only start a local program to a gateway over HTTP. It
 * forwards messages as they are and decides nothing: the gateway sees the token on every call.
 */
export async function bridge(options: {
  url: string;
  token: string;
  input: Readable;
  output: Writable;
  onProblem?: (message: string) => void;
}): Promise<void> {
  let version: string | undefined;
  const send = (message: unknown) => options.output.write(`${JSON.stringify(message)}\n`);
  const running = new Set<Promise<void>>();
  const abort = new AbortController();

  const forward = async (line: string): Promise<void> => {
    let message: Message;
    try {
      message = JSON.parse(line) as Message;
    } catch {
      send({ jsonrpc: '2.0', id: null, error: { code: -32700, message: 'Parse error' } });
      return;
    }
    const { id, method, params } = message;
    // The newer protocol states its version in every message, the older one agrees on it once.
    const stated = params?._meta?.['io.modelcontextprotocol/protocolVersion'];
    const used = typeof stated === 'string' ? stated : version;
    const name = params?.name ?? params?.uri;
    try {
      const response = await fetch(options.url, {
        method: 'POST',
        headers: {
          authorization: `Bearer ${options.token}`,
          'content-type': 'application/json',
          accept: 'application/json, text/event-stream',
          ...(used && method !== 'initialize' ? { 'mcp-protocol-version': used } : {}),
          ...(typeof stated === 'string' && method ? { 'mcp-method': method } : {}),
          ...(typeof stated === 'string' && typeof name === 'string'
            ? { 'mcp-name': headerValue(name) }
            : {}),
        },
        body: line,
        redirect: 'error',
        signal: abort.signal,
      });
      const deliver = (text: string): boolean => {
        const reply = JSON.parse(text) as Message & { jsonrpc?: string };
        if (reply.jsonrpc !== '2.0') return false;
        if (method === 'initialize' && reply.result?.protocolVersion) version = reply.result.protocolVersion;
        send(reply);
        return true;
      };
      if (response.headers.get('content-type')?.startsWith('text/event-stream')) {
        for await (const data of events(response.body!)) deliver(data);
        return;
      }
      const text = await response.text();
      if (id === undefined) return;
      if (text && isJson(text) && deliver(text)) return;
      const why =
        response.status === 401
          ? 'The gateway did not accept the token.'
          : (explanation(text) ?? `HTTP ${response.status}`);
      options.onProblem?.(why);
      send({ jsonrpc: '2.0', id, error: { code: -32603, message: why } });
    } catch (error) {
      if (abort.signal.aborted) return;
      const cause = (error as Error).cause as { code?: string } | undefined;
      const why = `The gateway at ${options.url} cannot be reached (${cause?.code ?? (error as Error).message}).`;
      options.onProblem?.(why);
      if (id !== undefined) send({ jsonrpc: '2.0', id, error: { code: -32603, message: why } });
    }
  };

  let initialized: Promise<void> | undefined;
  for await (const line of createInterface({ input: options.input, crlfDelay: Number.POSITIVE_INFINITY })) {
    if (!line.trim()) continue;
    // Everything after the handshake needs the version that the handshake settles.
    await initialized;
    const task = forward(line).finally(() => running.delete(task));
    running.add(task);
    if (line.includes('"initialize"')) initialized = task;
  }
  await Promise.race([Promise.all(running), new Promise(resolve => setTimeout(resolve, 5_000).unref())]);
  abort.abort();
}

const isJson = (text: string): boolean => {
  try {
    JSON.parse(text);
    return true;
  } catch {
    return false;
  }
};

/** Header values have to be plain ASCII. Everything else travels base64-encoded, as MCP defines. */
export function headerValue(value: string): string {
  return /^[\x21-\x7e]([\x20-\x7e]*[\x21-\x7e])?$/.test(value) && !value.startsWith('=?base64?')
    ? value
    : `=?base64?${Buffer.from(value).toString('base64')}?=`;
}

async function* events(body: ReadableStream<Uint8Array>): AsyncGenerator<string> {
  let buffer = '';
  const decoder = new TextDecoder();
  for await (const chunk of body as unknown as AsyncIterable<Uint8Array>) {
    buffer = (buffer + decoder.decode(chunk, { stream: true })).replace(/\r\n/g, '\n');
    let end = buffer.indexOf('\n\n');
    while (end !== -1) {
      const data = buffer
        .slice(0, end)
        .split('\n')
        .filter(l => l.startsWith('data:'))
        .map(l => l.slice(5).trimStart())
        .join('\n');
      buffer = buffer.slice(end + 2);
      if (data) yield data;
      end = buffer.indexOf('\n\n');
    }
  }
}

/** The message of an error that the gateway answered without JSON-RPC around it. */
function explanation(text: string): string | undefined {
  if (!isJson(text)) return undefined;
  const message = (JSON.parse(text) as { error?: { message?: unknown } } | null)?.error?.message;
  return typeof message === 'string' ? message : undefined;
}
