# Security

Uzda executes declared capabilities on behalf of a model-driven workflow. Treat harnesses, model output, tool output, and input documents as untrusted.

## Command tools

- Commands run with the Uzda process's operating-system permissions; they are not sandboxed.
- `shell: true` enables shell interpretation. Without it, command arguments are passed without shell interpretation.
- Model-generated arguments can still reach files, programs, and networks allowed to the process.
- Use OS/container isolation, least privilege, and reviewed tool schemas. Do not expose paths or commands the workflow should not access.

## HTTP tools and secrets

Native HTTP tools can make network requests. Review URLs, headers, schemas, redirect behavior, and response handling. Environment substitutions are allowed only in header values and require the `UZDA_REQ_` prefix. Header values are not written to traces or request dumps. Avoid putting secrets in manifests, prompts, command arguments, or tool output.

## HTTP servers and MCP

HTTP API, passthrough, and HTTP MCP modes bind to loopback by default and refuse non-loopback addresses. Optional bearer authentication does not replace network isolation. Origin checks are not authentication. Remote access requires a separately secured proxy and an explicit exposure review.

MCP tools run the same local commands and requests as the runtime. A cancellation does not undo an external side effect already performed.

## Model and trace limitations

Prompts are not an authorization boundary. Model output, tool output, and input documents may contain errors or adversarial instructions. Provider compatibility varies, and configured output/body limits can truncate data. Review trace contents before sharing them; traces can contain user messages, tool arguments, outputs, and model responses.
