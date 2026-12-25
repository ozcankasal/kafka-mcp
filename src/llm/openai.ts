import { readFileSync } from 'node:fs';
import OpenAI from 'openai';
import type { Config } from '../config.ts';
import { GatewayError } from '../core/errors.ts';
import { SUGGESTIONS } from './playbooks.ts';
import type { Dialogue, Provider, ToolSpec, Turn } from './provider.ts';

/**
 * Everything that speaks the Chat Completions protocol: OpenAI, Azure OpenAI, Ollama, vLLM,
 * LM Studio, OpenRouter, LiteLLM and others. Set base_url and model to match.
 */
export function openaiProvider(config: Config['assistant'], client = connect(config)): Provider {
  if (!config.model) throw new Error('assistant.model is required for the provider "openai".');
  const { model } = config;
  return {
    name: 'openai',
    model,
    suggestions: SUGGESTIONS,
    start: (system, tools) => new OpenAIDialogue(client, model, system, tools),
  };
}

function connect(config: Config['assistant']): OpenAI {
  const key = config.api_key_file
    ? readFileSync(config.api_key_file, 'utf8').trim()
    : process.env.OPENAI_API_KEY;
  return new OpenAI({
    maxRetries: 2,
    // Local servers need no key, but the SDK insists on one.
    apiKey: key || 'none',
    ...(config.base_url ? { baseURL: config.base_url } : {}),
  });
}

class OpenAIDialogue implements Dialogue {
  readonly #client: OpenAI;
  readonly #model: string;
  readonly #tools: OpenAI.Chat.Completions.ChatCompletionTool[];
  readonly #messages: OpenAI.Chat.Completions.ChatCompletionMessageParam[];

  constructor(client: OpenAI, model: string, system: string, tools: ToolSpec[]) {
    this.#client = client;
    this.#model = model;
    this.#messages = [{ role: 'system', content: system }];
    this.#tools = tools.map(t => ({
      type: 'function',
      function: { name: t.name, description: t.description, parameters: t.schema },
    }));
  }

  async next(
    input: Parameters<Dialogue['next']>[0],
    onText: (text: string) => void,
    signal: AbortSignal,
  ): Promise<Turn> {
    if ('text' in input) this.#messages.push({ role: 'user', content: input.text });
    else {
      for (const a of input.answers)
        this.#messages.push({ role: 'tool', tool_call_id: a.id, content: a.text });
    }
    let text = '';
    let reason: string | null = null;
    const calls: { id: string; name: string; args: string }[] = [];
    try {
      const stream = await this.#client.chat.completions.create(
        { model: this.#model, messages: this.#messages, tools: this.#tools, stream: true },
        { signal },
      );
      for await (const chunk of stream) {
        const [choice] = chunk.choices;
        if (!choice) continue;
        if (choice.delta.content) {
          text += choice.delta.content;
          onText(choice.delta.content);
        }
        for (const part of choice.delta.tool_calls ?? []) {
          calls[part.index] ??= { id: '', name: '', args: '' };
          const call = calls[part.index]!;
          if (part.id) call.id = part.id;
          if (part.function?.name) call.name = part.function.name;
          call.args += part.function?.arguments ?? '';
        }
        reason = choice.finish_reason ?? reason;
      }
    } catch (error) {
      throw toProblem(error);
    }

    // Some servers leave the id out. The answer still has to name one.
    const complete = calls
      .filter(Boolean)
      .map((c, i) => ({ ...c, id: c.id || `call_${this.#messages.length}_${i}` }));
    const cutOff = reason === 'length' || reason === 'content_filter';
    this.#messages.push({
      role: 'assistant',
      content: text || null,
      ...(complete.length && !cutOff
        ? {
            tool_calls: complete.map(c => ({
              id: c.id,
              type: 'function' as const,
              function: { name: c.name, arguments: c.args || '{}' },
            })),
          }
        : {}),
    });
    if (cutOff) {
      return {
        calls: [],
        problem: reason === 'length' ? 'The answer was cut off.' : 'The provider blocked this answer.',
      };
    }
    return { calls: complete.map(({ id, name, args }) => ({ id, name, input: parseArguments(args) })) };
  }
}

/** Broken JSON goes to the pipeline as it is, which refuses it and tells the model why. */
function parseArguments(text: string): unknown {
  try {
    return text ? JSON.parse(text) : {};
  } catch {
    return { unreadable_arguments: text.slice(0, 500) };
  }
}

function toProblem(error: unknown): unknown {
  if (error instanceof OpenAI.APIUserAbortError) return error;
  if (error instanceof OpenAI.AuthenticationError) {
    return new GatewayError(
      'upstream_error',
      'The model provider did not accept the API key of the gateway.',
      {
        cause: error,
      },
    );
  }
  if (error instanceof OpenAI.RateLimitError) {
    return new GatewayError(
      'rate_limited',
      'The model provider is limiting requests. Try again in a minute.',
      {
        retryable: true,
        cause: error,
      },
    );
  }
  if (error instanceof OpenAI.APIError) {
    return new GatewayError(
      'upstream_error',
      `The model provider answered with an error (${error.status ?? 'connection'}).`,
      {
        cause: error,
      },
    );
  }
  return error;
}
