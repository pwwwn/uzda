<div class="landing-intro">
<h1>Uzda</h1>
<p class="landing-lead">A declarative LLM harness constructor and runtime for AI agents. Make the decisions that shape a model's work—context, tools, stages, history, and limits—explicit, editable, and testable. A compact Rust runtime makes that control practical from hosted endpoints to constrained local inference, without a Python environment or heavyweight agent platform.</p>
<p class="landing-actions"><a href="quickstart.html">Build your first harness</a><a href="overview.html">Understand the harness model</a></p>
</div>

## Start with the task you have

<ul class="doc-index">
<li><a href="quickstart.html">Quickstart</a><span class="doc-summary">Configure a model endpoint, validate a harness, and run it.</span></li>
<li><a href="harness-manifest.html">Harness manifest</a><span class="doc-summary">The complete reference for models, context, stages, tools, and budgets.</span></li>
<li><a href="cli-and-chat.html">CLI and chat</a><span class="doc-summary">Run one request, script turns, or work interactively.</span></li>
<li><a href="mcp.html">Build an MCP server</a><span class="doc-summary">Expose eligible local harness capabilities through supported transports.</span></li>
<li><a href="http-api.html">HTTP API and proxy</a><span class="doc-summary">Run sessions over HTTP or route Chat Completions through Uzda.</span></li>
<li><a href="traces-and-debugging.html">Glass-box traces</a><span class="doc-summary">Inspect execution records and understand request reconstruction.</span></li>
<li><a href="security.html">Security and trust boundaries</a><span class="doc-summary">Understand command permissions, network exposure, and trace data.</span></li>
<li><a href="examples.html">Examples</a><span class="doc-summary">Choose a minimal, multi-stage, or tool-driven harness.</span></li>
<li><a href="development.html">Development</a><span class="doc-summary">Build, test, and verify the project.</span></li>
</ul>

## Why make the harness explicit?

Most AI agents share a simple operational shape: assemble context, ask a model, dispatch a requested tool, add the result, and continue. The meaningful differences are in the context, tools, stages, and limits—not in how much application scaffolding surrounds the exchange. Yet those choices are often scattered through application code, so even a small experiment can require changing and rebuilding the whole stack. Uzda makes the harness—the part that changes most often—an explicit, executable artifact: what a model sees, which actions it can take, how work is divided, and how much execution it gets.

Uzda's bet is that this engineering should be portable and cheap to run, not trapped inside a heavyweight app. The published Linux x86_64 GNU archive, including examples, is about 2.7 MB; release builds use static C runtime linkage for Linux GNU/musl and Windows MSVC targets. That matters when the model is small and inference is constrained: place the model endpoint on suitable available hardware, then use explicit context, tools, stages, and limits to make the most of it. Uzda orchestrates requests; it does not run inference or guarantee that every endpoint works on every device.

Keep a harness in YAML and ordinary files; revise one component without rewriting the orchestrator; compare candidate files and evaluate them. External tooling can generate variants and search over components with grid search, evolutionary search, or other methods. This is especially useful with small models and constrained inference, where context and tools must be deliberate. Uzda validates and runs candidates; it does not include the optimizer or make a weak model stronger by magic.

## Compose for the work at hand

A harness is not a fixed agent template. Compose its context, stages, tools, profiles, and budgets for the workflow you need. The current runtime can execute an AI agent directly, expose eligible local tools through an inbound MCP server, or proxy OpenAI-compatible Chat Completions through a selected provider. These are current implementations, not a complete catalog of what harnesses can express; their contracts are distinct.

## Glass box: from definition to execution

The manifest and referenced files are inspectable. Tool capabilities are declared. Runs produce readable YAML traces. The trace is the state-bearing execution record: its entries let the runtime reconstruct message context at a selected point without a separate opaque session database. Together, the harness and trace let you compare the intended setup with the recorded run instead of debugging only from a final answer.

A trace is not a self-contained snapshot of every request byte: reconstruction depends on the referenced files and configuration. Loop recovery may revise a failed attempt. Review traces before sharing them because they can contain user content and tool data.

## Scope and status

Uzda calls a model endpoint you configure; it does not host a model. Commands run with the Uzda process's operating-system permissions and are not sandboxed. MCP protocol tests do not establish official conformance or compatibility with a particular client release. The project is pre-release; documentation describes the current source tree, not a compatibility promise.
