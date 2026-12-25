import { newId } from '../core/secrets.ts';
import { PLAYBOOKS, type Script, SUGGESTIONS } from './playbooks.ts';
import type { Dialogue, Provider, Turn } from './provider.ts';

/**
 * Answers without a language model. Each playbook is a written answer with the tool calls it
 * needs, and fills in what those calls return. It makes the assistant work offline, costs nothing
 * and gives the tests something exact to check. For anything else, configure a model.
 */
export function recordedProvider(): Provider {
  return {
    name: 'recorded',
    model: 'recorded answers',
    suggestions: SUGGESTIONS,
    start: () => new RecordedDialogue(),
  };
}

class RecordedDialogue implements Dialogue {
  #script: Script | undefined;

  async next(input: Parameters<Dialogue['next']>[0], onText: (text: string) => void): Promise<Turn> {
    let step: ReturnType<Script['next']>;
    if ('text' in input) {
      const playbook = PLAYBOOKS.find(p => p.match.test(input.text)) ?? PLAYBOOKS.at(-1)!;
      this.#script = playbook.run(input.text);
      step = this.#script.next([]);
    } else {
      step = this.#script!.next(input.answers.map(a => a.data));
    }
    while (!step.done) {
      const value = step.value;
      if ('calls' in value) {
        return { calls: value.calls.map(([name, args]) => ({ id: newId('call'), name, input: args })) };
      }
      onText(value.say);
      step = this.#script!.next([]);
    }
    return { calls: [] };
  }
}
