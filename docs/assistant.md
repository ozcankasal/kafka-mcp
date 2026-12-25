# Assistant

The console has an assistant that uses the same tools, with the permissions of whoever is signed in. It is the quickest way to see what an agent could do for you. Your own MCP client does not need it.

It works in three ways:

| `provider` | What answers | Needs |
| :-- | :-- | :-- |
| `recorded` | Written answers for common questions, filled with live data from your cluster | Nothing. This is the default. |
| `anthropic` | Claude, through the official SDK | A sign-in or an API key |
| `openai` | Everything that speaks the Chat Completions protocol: OpenAI, Azure OpenAI, Ollama, vLLM, LM Studio, OpenRouter, LiteLLM | An address, a model, and usually a key |

The console always says which one is answering.

## Claude

```yaml
assistant:
  provider: anthropic
```

```bash
ant auth login   # or set ANTHROPIC_API_KEY, ant CLI: https://platform.claude.com/docs/en/cli-sdks-libraries/cli/quickstart
```

A container has no browser, so give it a key in a file, with `api_key_file`, or in the variable `ANTHROPIC_API_KEY`.

The model is `claude-opus-5-6` unless `model` says otherwise. It needs an organization with 30 days of data retention. With zero data retention, set `model: claude-opus-5-5`. When a safety classifier declines a question, the API passes it to another Claude model by itself.

## OpenAI and Azure OpenAI

```yaml
assistant:
  provider: openai
  model: <a model of yours that can call tools>
  api_key_file: /run/secrets/openai-key       # or the variable OPENAI_API_KEY
  # Azure: the address of your resource
  # base_url: https://<resource>.openai.azure.com/openai/v1
```

## A model on your own machine

```yaml
assistant:
  provider: openai
  model: <a model that can call tools>
  base_url: http://localhost:11434/v1         # Ollama. vLLM: http://localhost:8000/v1
```

From a container, your machine is `host.docker.internal`, not `localhost`. Choose a model that is good at calling tools. Small models tend to invent arguments. The gateway refuses those, but the conversation gets long.

## With the development cluster

`compose.yaml` passes these variables on:

```bash
ASSISTANT_PROVIDER=openai ASSISTANT_MODEL=<model> ASSISTANT_BASE_URL=http://host.docker.internal:11434/v1 \
  docker compose up -d gateway
```

## What leaves your network

With `anthropic`, or `openai` and a remote address, the question and the answers of the tools go to that provider. Records are masked before that, like for every other client. The assistant cannot read records unmasked, not even for somebody who may.

The assistant asks for approval like everybody else, stops after `max_steps` rounds (12 unless you change it), and appears in the audit log as "assistant", on behalf of the person who asked.

## What is tested

The recorded answers run in every test against a real cluster. The two adapters are tested against stand-ins that speak the protocols of the providers, not against the paid services themselves. If yours behaves differently, please open an issue.
