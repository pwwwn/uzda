<div class="hero">
<p class="eyebrow">Agent runtime</p>
<h1>Uzda</h1>
<p class="lead">Uzda reads YAML harness manifests, calls OpenAI-compatible model APIs, executes declared command and HTTP tools, and records YAML traces.</p>
<p class="actions"><a class="btn primary" href="quickstart.html">Quickstart</a><a class="btn" href="harness-manifest.html">Harness manifest</a><a class="btn" href="https://github.com/pwwwn/uzda">Source code</a></p>
</div>

<div class="cards">
<a class="card" href="overview.html"><h3>Overview</h3><p>How a run flows: manifest, stages, tools, trace.</p></a>
<a class="card" href="quickstart.html"><h3>Quickstart</h3><p>Build, validate, and run the chat example.</p></a>
<a class="card" href="harness-manifest.html"><h3>Harness manifest</h3><p>Every manifest section, field by field.</p></a>
<a class="card" href="cli-and-chat.html"><h3>CLI and chat</h3><p>Commands, interactive keys, and script mode.</p></a>
<a class="card" href="http-api.html"><h3>HTTP API</h3><p>Run and session endpoints, passthrough proxy.</p></a>
<a class="card" href="mcp.html"><h3>MCP</h3><p>Expose local harness tools over MCP transports.</p></a>
<a class="card" href="traces-and-debugging.html"><h3>Traces and debugging</h3><p>Where traces live and how to read them.</p></a>
<a class="card" href="security.html"><h3>Security</h3><p>Trust boundaries and what is not sandboxed.</p></a>
<a class="card" href="examples.html"><h3>Examples</h3><p>Chat, mood, and file-sorter harnesses.</p></a>
<a class="card" href="development.html"><h3>Development</h3><p>Build, test, and repository layout.</p></a>
</div>

## What Uzda is not

- It is not a model trainer, and it does not load or change model weights.
- It does not start a model provider; point a harness at a provider you run.
- It does not sandbox command tools; they run with the Uzda process's OS permissions.
- It does not guarantee that traces are clean training data.

## Related projects

Uzda is developed alongside separate executables, each in its own repository:
[Ryskat](https://github.com/pwwwn/ryskat) evaluates harness candidates,
[Zhereb](https://github.com/pwwwn/zhereb) builds artifacts from declared sources, and
[Manezh](https://github.com/pwwwn/manezh) is for observability. Uzda does not link their code.

## Status

The project is pre-release. This documentation describes the current source tree, not a compatibility promise. Uzda is released under the MIT license.
