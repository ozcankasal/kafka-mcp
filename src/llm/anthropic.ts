import { readFileSync } from 'node:fs';
import Anthropic from '@anthropic-ai/sdk';
import type { Config } from '../config.ts';
import { GatewayError } from '../core/errors.ts';
import { SUGGESTIONS } from './playbooks.ts';
import type { Dialogue, Provider, ToolSpec, Turn } from './provider.ts';

type Beta = Anthropic.Beta.Messages.BetaMessageParam;

/** Claude, through the official SDK. */
export function anthropicProvider(config: Config['assistant'], client = connect(config)): Provider {
  const model = config.model ?? 'claude-opus-5-6';
  return {
    name: 'anthropic',
    model,
    suggestions: SUGGESTIONS,
    start: (system, tools) => new AnthropicDialogue(client, model, system, tools),
  };
}

function connect(config: Config['assistant']): Anthropic {
  // Without a key file the SDK looks for ANTHROPIC_API_KEY and for the profile of "ant auth login".
  return new Anthropic({
    maxRetries: 2,
    ...(config.api_key_file ? { apiKey: readFileSync(config.api_key_file, 'utf8').trim() } : {}),
    ...(config.base_url ? { baseURL: config.base_url } : {}),
  });
}

class AnthropicDialogue implements Dialogue {
  readonly #client: Anthropic;
  readonly #model: string;
  readonly #system: string;
  readonly #tools: Anthropic.Beta.Messages.BetaTool[];
  readonly #messages: Beta[] = [];

  constructor(client: Anthropic, model: string, system: string, tools: ToolSpec[]) {
    this.#client = client;
    this.#model = model;
    this.#system = system;
    // Inputs are not streamed eagerly: the API then checks them, and a change to Kafka must never
    // run on arguments that were cut off.
    this.#tools = tools.map(t => ({
      name: t.name,
      description: t.description,
      input_schema: t.schema as Anthropic.Beta.Messages.BetaTool.InputSchema,
    }));
  }

  async next(
    input: Parameters<Dialogue['next']>[0],
    onText: (text: string) => void,
    signal: AbortSignal,
  ): Promise<Turn> {
    this.#messages.push({
      role: 'user',
      content:
        'text' in input
          ? input.text
          : input.answers.map(a => ({
              type: 'tool_result' as const,
              tool_use_id: a.id,
              content: a.text,
              is_error: a.failed,
            })),
    });
    while (true) {
      const message = await this.#request(onText, signal);
      if (message.stop_reason === 'pause_turn') {
        this.#messages.push({ role: 'assistant', content: message.content });
        continue;
      }
      if (message.stop_reason === 'refusal') {
        // A refused turn is not part of the conversation.
        this.#messages.pop();
        return { calls: [], problem: 'The model declined to answer this.' };
      }
      this.#messages.push({ role: 'assistant', content: message.content });
      const calls = message.content.filter(block => block.type === 'tool_use');
      if (message.stop_reason === 'tool_use') {
        return { calls: calls.map(({ id, name, input: args }) => ({ id, name, input: args })) };
      }
      if (calls.length) {
        // The answer was cut off in the middle of a call. Say so instead of running half of it.
        this.#messages.push({
          role: 'user',
          content: calls.map(c => ({
            type: 'tool_result' as const,
            tool_use_id: c.id,
            content: 'Not run, because the answer was cut off.',
            is_error: true,
          })),
        });
      }
      return {
        calls: [],
        ...(message.stop_reason === 'end_turn' ? {} : { problem: 'The answer was cut off.' }),
      };
    }
  }

  async #request(
    onText: (text: string) => void,
    signal: AbortSignal,
  ): Promise<Anthropic.Beta.Messages.BetaMessage> {
    try {
      const stream = this.#client.beta.messages.stream(
        {
          model: this.#model,
          max_tokens: 16_000,
          thinking: { type: 'adaptive' },
          output_config: { effort: 'medium' },
          cache_control: { type: 'ephemeral' },
          // When a safety check stops the request, another model answers it instead.
          betas: ['server-side-fallback-2026-07-01'],
          fallbacks: 'default',
          system: this.#system,
          tools: this.#tools,
          messages: this.#messages,
        },
        { signal },
      );
      stream.on('text', delta => onText(delta));
      return await stream.finalMessage();
    } catch (error) {
      throw toProblem(error);
    }
  }
}

function toProblem(error: unknown): unknown {
  if (error instanceof Anthropic.APIUserAbortError) return error;
  if (error instanceof Anthropic.AuthenticationError) {
    return new GatewayError(
      'upstream_error',
      'The Claude API did not accept the credentials of the gateway.',
      {
        cause: error,
      },
    );
  }
  if (error instanceof Anthropic.RateLimitError) {
    return new GatewayError('rate_limited', 'The Claude API is limiting requests. Try again in a minute.', {
      retryable: true,
      cause: error,
    });
  }
  if (error instanceof Anthropic.APIError) {
    return new GatewayError(
      'upstream_error',
      `The Claude API answered with an error (${error.status ?? 'connection'}).`,
      {
        cause: error,
      },
    );
  }
  return error;
}
