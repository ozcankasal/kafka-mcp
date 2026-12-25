import { z } from 'zod';
import { GatewayError, toErrorBody } from '../core/errors.ts';
import { type Caller, inputSchema } from '../core/pipeline.ts';
import { newId } from '../core/secrets.ts';
import type { Gateway } from '../gateway.ts';
import { INSTRUCTIONS, toResult } from '../mcp/server.ts';
import { anthropicProvider } from './anthropic.ts';
import { openaiProvider } from './openai.ts';
import type { Dialogue, Provider, ToolAnswer } from './provider.ts';
import { recordedProvider } from './recorded.ts';

export const conversationSchema = z.strictObject({
  conversation: z.string().max(60).optional(),
  text: z.string().trim().min(1).max(8_000),
  /** Limits the assistant to this role on top of the person's own permissions. */
  role: z.string().max(80).optional(),
});

export type AssistantEvent =
  | { type: 'start'; conversation: string }
  | { type: 'text'; text: string }
  | { type: 'call'; id: string; name: string; title: string; input: unknown }
  | { type: 'result'; id: string; ok: boolean; untrusted: boolean; request_id: string; data: unknown }
  | { type: 'problem'; message: string }
  | { type: 'end' };

interface Conversation {
  owner: string;
  role: string | undefined;
  dialogue: Dialogue;
  usedAt: number;
  busy: boolean;
}

const IDLE = 2 * 3_600_000;
const MAX_CONVERSATIONS = 200;

/**
 * The assistant in the console. It acts as the signed-in person, or as less when a role narrows
 * it, and every tool call takes the same path as a call from any MCP client.
 */
export class Assistant {
  readonly #gateway: Gateway;
  readonly #provider: Provider;
  readonly #conversations = new Map<string, Conversation>();

  constructor(gateway: Gateway, provider = createProvider(gateway)) {
    this.#gateway = gateway;
    this.#provider = provider;
  }

  describe() {
    const { name, model, suggestions } = this.#provider;
    return {
      provider: name,
      model,
      suggestions,
      roles: this.#gateway.directory.roles().map(r => ({ name: r.name, description: r.description })),
    };
  }

  async *answer(
    person: Caller,
    input: z.output<typeof conversationSchema>,
    signal: AbortSignal,
  ): AsyncGenerator<AssistantEvent> {
    const { log, config, pipeline } = this.#gateway;
    let conversation: Conversation | undefined;
    let id = '';
    // A history that ends in the middle of a turn cannot be continued.
    let settled = false;
    try {
      const [key, found] = this.#open(person, input.conversation, input.role);
      conversation = found;
      id = key;
      conversation.busy = true;
      yield { type: 'start', conversation: id };

      const events: AssistantEvent[] = [];
      let wake = () => {};
      const onText = (text: string) => {
        events.push({ type: 'text', text });
        wake();
      };
      let next: Parameters<Dialogue['next']>[0] = { text: input.text };
      for (let step = 0; ; step++) {
        if (step === config.assistant.max_steps) {
          yield { type: 'problem', message: `Stopped after ${step} steps. Ask for something smaller.` };
          break;
        }
        let done = false;
        const turn = conversation.dialogue.next(next, onText, signal).finally(() => {
          done = true;
          wake();
        });
        turn.catch(() => {});
        while (!done || events.length) {
          if (events.length) yield events.shift()!;
          else
            await new Promise<void>(resolve => {
              wake = resolve;
              if (done || events.length) resolve();
            });
        }
        const { calls, problem } = await turn;
        if (problem) yield { type: 'problem', message: problem };
        if (!calls.length) {
          settled = true;
          break;
        }

        const answers: ToolAnswer[] = [];
        for (const call of calls) {
          const title = pipeline.operations.get(call.name)?.title ?? call.name;
          yield { type: 'call', id: call.id, name: call.name, title, input: call.input };
          const reply = await pipeline.execute(
            this.#caller(person, conversation.role),
            call.name,
            call.input,
          );
          const { content, isError } = toResult(reply);
          const data = reply.ok ? reply.data : { error: reply.error };
          answers.push({
            id: call.id,
            text: content.map(part => ('text' in part ? part.text : '')).join('\n'),
            failed: isError === true,
            data,
          });
          yield {
            type: 'result',
            id: call.id,
            ok: reply.ok,
            untrusted: reply.ok && reply.untrusted,
            request_id: reply.requestId,
            data,
          };
        }
        next = { answers };
      }
    } catch (error) {
      if (signal.aborted) return;
      const requestId = newId('req');
      const problem = toErrorBody(error, requestId);
      const cause = error instanceof Error ? (error.cause ?? error) : error;
      log({ level: 'error', event: 'assistant_failed', request_id: requestId, cause: String(cause) });
      yield { type: 'problem', message: problem.message };
    } finally {
      if (conversation) {
        conversation.busy = false;
        conversation.usedAt = Date.now();
        if (!settled) this.#conversations.delete(id);
      }
    }
    yield { type: 'end' };
  }

  /** Permissions are looked up again for every call, as they are for MCP clients. */
  #caller(person: Caller, role: string | undefined): Caller {
    const { directory } = this.#gateway;
    const access = directory.access(person.principal.id);
    if (!access) throw new GatewayError('denied', 'Your account is disabled.');
    const narrowedTo = role === undefined ? undefined : directory.role(role);
    if (role !== undefined && !narrowedTo)
      throw new GatewayError('denied', `Role "${role}" no longer exists.`);
    return {
      ...access,
      via: 'assistant',
      credentialId: person.credentialId,
      client: `${this.#provider.name}/${this.#provider.model}`,
      narrowedTo,
    };
  }

  #open(person: Caller, id: string | undefined, role: string | undefined): [string, Conversation] {
    const now = Date.now();
    for (const [key, c] of this.#conversations)
      if (!c.busy && c.usedAt < now - IDLE) this.#conversations.delete(key);
    if (id !== undefined) {
      const found = this.#conversations.get(id);
      if (!found || found.owner !== person.principal.id || found.role !== role) {
        throw new GatewayError('precondition_failed', 'This conversation has ended. Start a new one.');
      }
      if (found.busy) throw new GatewayError('conflict', 'Wait for the current answer.');
      return [id, found];
    }
    if (this.#conversations.size >= MAX_CONVERSATIONS) {
      const oldest = [...this.#conversations]
        .filter(([, c]) => !c.busy)
        .sort((a, b) => a[1].usedAt - b[1].usedAt)[0];
      if (!oldest)
        throw new GatewayError('rate_limited', 'Too many conversations at the same time.', {
          retryable: true,
        });
      this.#conversations.delete(oldest[0]);
    }
    const { pipeline, config } = this.#gateway;
    const caller = this.#caller(person, role);
    const tools = [...pipeline.operations.values()]
      .filter(op => pipeline.offers(caller, op))
      .map(op => ({
        name: op.name,
        description: op.description,
        schema: z.toJSONSchema(inputSchema(op), { io: 'input' }) as Record<string, unknown>,
      }));
    const system = `${INSTRUCTIONS}

You are the assistant in the console of this gateway. You act for ${JSON.stringify(person.principal.name)}${role ? `, limited to the role "${role}"` : ''}.
Clusters: ${config.clusters.map(c => `${c.id} (${c.environment})`).join(', ')}.
Answer in the language of the question. Lead with the answer, then the numbers behind it, in short sentences. Use Markdown lists or tables only for several like items. Say what you measured and what you conclude from it. When a change needs approval, give the link and stop.`;
    const created: Conversation = {
      owner: person.principal.id,
      role,
      dialogue: this.#provider.start(system, tools),
      usedAt: now,
      busy: false,
    };
    const key = newId('con');
    this.#conversations.set(key, created);
    return [key, created];
  }
}

function createProvider({ config }: Gateway): Provider {
  if (config.assistant.provider === 'anthropic') return anthropicProvider(config.assistant);
  if (config.assistant.provider === 'openai') return openaiProvider(config.assistant);
  return recordedProvider();
}
