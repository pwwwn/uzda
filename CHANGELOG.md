# Changelog

All notable changes to Uzda are documented here. Version 0.0.1 is the planned initial release; earlier repository history was pre-release development.

## [0.0.1] - Unreleased

Initial release baseline.

- Agent runtime with named harness stages, OpenAI-compatible model profiles, command tools, native HTTP request tools, and trace recording.
- Interactive chat and scripted run modes with bounded loop detection and recovery.
- Local harness-router HTTP API and OpenAI-compatible Chat Completions passthrough.
- MCP tool serving over stdio, Streamable HTTP, stateless JSON-RPC HTTP, and HTTP+SSE transports.
- Flat tool-result trace records, request inspection, prompt/file includes, and local examples.
- Linux `.deb`, `.rpm`, and tar.gz artifacts; Windows `.zip` and Unix tar.gz binaries are built by the release workflow for supported targets.

This version is an early, pre-alpha baseline. Interfaces may change between releases; command tools execute with the permissions of the Uzda process and are not sandboxed.
