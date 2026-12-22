# Harness Manifest

A harness is a YAML document. Declarations are named records, and references such as `prompt`, `calls`, `skills`, `model`, and `next` use declared names. The first stage is the entry stage. Unknown fields are rejected; there is no automatic legacy-manifest migration.

## Minimal example

```yaml
models:
  - name: default
    url: http://127.0.0.1:9931/v1
    id: default
    params: {temperature: 0, reasoning: false}

prompts:
  - name: brief
    text: |
      Answer directly. State assumptions when they materially affect the answer.

cmds:
  - name: read
    run: cat {path}
    desc: Read a file.

stages:
  - name: investigate
    desc: Gather information before answering.
    prompt: [brief]
    calls: [read]
    next: [answer]
  - name: answer
    desc: Respond to the user.
    prompt: [brief]

budget: {turns: 30, time: 120}
```

When `stages` is omitted, Uzda constructs a default stage from configured prompts, tools, and skills. `budget.turns` defaults to 30; `budget.time` is an optional session limit in seconds.

## Models and stages

A model profile has a `name` and may provide `url`, `id`, and generation `params`. A model-backed run or chat harness needs a provider URL. A stage can select a model and override generation parameters. Stage transitions are made available as `transfer_to_<stage>` model calls, but the model chooses whether to use them.

## Prompts, messages, and includes

Prompt text can be inline or loaded from a UTF-8 file with `!file` or the supported explicit `path:` form. Use `!include` for YAML/JSON data, for example schemas or history records:

```yaml
prompts:
  - name: base
    text: !file prompts/base.md
cmds:
  - name: read
    run: cat {path}
    schema: !include schemas/read.yaml
```

Includes resolve relative to the file containing the reference. Absolute paths, directory references, traversal outside the manifest directory, and symlink escapes are rejected. Includes are size-bounded and cycles are rejected. Saved traces do not resolve manifest tags.

A `messages` entry can be an inline trace sequence or a file. Select it with `history.use`; `overlay` adds it before live history and `replace` uses it instead of prior live history while retaining the current user message. History policies can bound turn count or context share; shortcuts include `full`, `brief` (last 10 records), and `none` (from the latest user record).

## Command tools (`cmds`)

Command tools invoke external programs. `run` is an argument template; shell interpretation is disabled by default. A JSON Schema-compatible `schema` validates arguments before parameter substitution. `shell: true` enables shell interpretation and cannot be combined with a schema. Optional fields include `desc`, `timeout` (30 seconds by default), and Unix `uid`/`gid`. A nonzero exit code is returned as tool output with a string status.

Command tools are not sandboxed. See [Security](security.md).

## Native HTTP tools (`reqs`)

A request declares exactly one verb field: `get`, `post`, `put`, `patch`, or `delete`. Its value is the URL, including any query string. `body` is a structured JSON map; `text` is a raw string body; at most one may be supplied. Defaults are `application/json` and `text/plain` respectively, and explicit headers can override them.

```yaml
reqs:
  - name: search_docs
    get: https://docs.example.test/search?q={query}
    headers:
      Authorization: 'Bearer {env:UZDA_REQ_TOKEN}'
    rows: results
    pick:
      title: title
      url: url
    limit: 5
    timeout: 10
    desc: Search the documentation index.
```

The URL scheme and host must be literal. Placeholders are supported in path, query, and fragment positions; path and query values are encoded. Without a schema, placeholders define required string arguments. Environment references are allowed only in header values, must use the `UZDA_REQ_` prefix, and fail if missing. Header values are not written to traces or request dumps.

Raw response bodies are capped at 1 MiB before parsing; rendered tool output is capped at 32 KiB by default. Same-origin redirects are followed up to three times; cross-origin redirects are blocked. Non-2xx responses are completed requests and use the numeric status as a string. `pick` requires JSON. `rows` projects fields relative to each array item; without `rows`, picks resolve from the root. Paths support dotted keys, numeric indexes (`items[0]`), and array traversal (`items[]`). Projection occurs before `limit`, rendering, and final truncation.

## Skills

A skill provides instruction text in `instr` and an optional description. It is available only to stages that reference it. Successful activation records the activation, not the instruction text. A planning request reads the current instruction file and disables tool calls for that request.
