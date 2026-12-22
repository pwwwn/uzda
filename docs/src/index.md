<div class="landing-intro">
<h1>Uzda</h1>
<p class="landing-lead">An agent runtime for YAML-defined harnesses. Uzda calls OpenAI-compatible model APIs, runs declared command and HTTP tools, and records what happened in trace files.</p>
<p class="landing-actions"><a href="quickstart.html">Read the quickstart</a><a href="harness-manifest.html">Browse the harness reference</a></p>
</div>

## Documentation

<ul class="doc-index">
<li><a href="overview.html">Overview</a><span class="doc-summary">The shape of a run: manifest, stages, tools, and trace.</span></li>
<li><a href="quickstart.html">Quickstart</a><span class="doc-summary">Build Uzda, validate a harness, and run the chat example.</span></li>
<li><a href="harness-manifest.html">Harness manifest</a><span class="doc-summary">Sections, fields, and the rules they follow.</span></li>
<li><a href="cli-and-chat.html">CLI and chat</a><span class="doc-summary">Commands, interactive sessions, and script mode.</span></li>
<li><a href="http-api.html">HTTP API</a><span class="doc-summary">Run and session endpoints, plus the passthrough proxy.</span></li>
<li><a href="mcp.html">MCP</a><span class="doc-summary">Expose local harness tools over MCP transports.</span></li>
<li><a href="traces-and-debugging.html">Traces and debugging</a><span class="doc-summary">Where traces are written and how to inspect them.</span></li>
<li><a href="security.html">Security</a><span class="doc-summary">Trust boundaries and command execution permissions.</span></li>
<li><a href="examples.html">Examples</a><span class="doc-summary">Chat, mood, and file-sorter harnesses.</span></li>
<li><a href="development.html">Development</a><span class="doc-summary">Build, tests, and repository layout.</span></li>
</ul>

## Project

Uzda does not load or change model weights, start a model provider, or sandbox command tools. Commands run with the operating-system permissions of the Uzda process. Traces are not guaranteed to be clean training data.

Uzda is pre-release; this documentation describes the current source tree, not a compatibility promise. The project is released under the MIT license.

Related projects: [Ryskat](https://github.com/pwwwn/ryskat) evaluates harness candidates, [Zhereb](https://github.com/pwwwn/zhereb) builds artifacts from declared sources, and [Manezh](https://github.com/pwwwn/manezh) is for observability. Uzda does not link their code.
