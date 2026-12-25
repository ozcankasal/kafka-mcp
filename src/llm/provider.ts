export interface ToolSpec {
  name: string;
  description: string;
  schema: Record<string, unknown>;
}

export interface ToolCall {
  id: string;
  name: string;
  input: unknown;
}

export interface ToolAnswer {
  id: string;
  /** What a language model reads. Kafka content in it is marked as untrusted. */
  text: string;
  failed: boolean;
  /** The same answer as data, for the recorded provider. */
  data: any;
}

export interface Turn {
  calls: ToolCall[];
  /** Set when the answer ended early, in words for the user. */
  problem?: string;
}

/**
 * One conversation. It keeps the history in the format of its provider and only ever adds to it,
 * because models tie their reasoning to the exact conversation that produced it.
 */
export interface Dialogue {
  next(
    input: { text: string } | { answers: ToolAnswer[] },
    onText: (text: string) => void,
    signal: AbortSignal,
  ): Promise<Turn>;
}

export interface Provider {
  readonly name: 'recorded' | 'anthropic' | 'openai';
  readonly model: string;
  /** Questions that work well, to start with. */
  readonly suggestions: string[];
  start(system: string, tools: ToolSpec[]): Dialogue;
}
