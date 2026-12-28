# Security

Report a vulnerability privately with
[Report a vulnerability](https://github.com/ashwingopalsamy/mcp-idempotency/security/advisories/new).
Please do not open a public issue or pull request.

Include the version or commit, the store, the tool's effect, and the steps or a
failing test.

Examples of what counts:

- a keyed call that acts twice where the documentation says it cannot
- a caller who gets the result or status of another scope's key
- "not started" or "released" about a call that may have acted
- stored results that another user of the machine can read
- input from a client that crashes or stalls the server

The limits listed under "What it cannot do" in the README are known. Fixes go to
the latest release and `main`.
