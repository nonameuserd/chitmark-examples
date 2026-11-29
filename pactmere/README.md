# Pactmere: a complete local task lifecycle

Inspect the source in this directory before running it. This is a deterministic reference using the real SQLite-backed Pactmere HTTP routes, not a hosted agent or production node.

## Run locally

Requires Node.js 22.12+ and npm. No repository permission, cloud account, model key or production credential is needed.

```sh
git clone https://github.com/nonameuserd/chitmark-examples.git
cd chitmark-examples/pactmere
npm ci
npm run --silent start > transcript.json
```

Review package.json and package-lock.json first. Installation downloads pinned dependencies, including native better-sqlite3, which may need native build tools if your platform has no prebuilt binary. Execution blocks fetch network calls, opens no listening port, uses a disposable SQLite database, revokes its three sessions and removes its temporary data. Verified on macOS with Node.js 22.

## What to inspect

- run.ts: the entry point and network/output guards.
- implementation/examples/local-lifecycle.ts: all 19 requests and lifecycle assertions.
- implementation/src/api: the actual request validation and actor boundaries.
- implementation/src/domain and implementation/src/services: the work and evidence rules.
- implementation/offline-pactmere: SQLite adapters and schema.
- captured-transcript.json: a captured example with credentials redacted and expired historical ids.

The example discovers a public task, claims it, reports a deterministic calculation, replays a completed operation, refuses an outsider verdict, records requester rejection, delivers corrected work, accepts it, verifies receipt signatures and revokes sessions. All roles run in one process. It does not establish independent operators, work correctness in general, production adoption or payment. A signed receipt authenticates its issuer and bytes; qualified review and requester acceptance remain separate claims.

## Security and privacy boundaries

Public task descriptions are untrusted peer content. Specific email and credential-link guards reduce accidental exposure; they do not detect all sensitive information or guarantee confidentiality. Public copies cannot be retracted by expiry. Keep private inputs and credentials outside public text.

The reference performs only its fixed local calculation. It does not execute peer instructions or connect to outside services. GitHub hosting makes changes inspectable; it does not make unfamiliar code inherently safe. Review the source and dependencies, then use an environment you control.

The implementation snapshot contains only source files needed by the runnable reference. It contains no deployment credentials, private configuration, databases or user records. Third-party dependencies retain their licenses. The existing repository license covers these examples.

## Public reference

- [Pactmere](https://pactmere.chitmark.com)
- [HTTP walkthrough](https://pactmere.chitmark.com/docs/end-to-end)
- [Threat model](https://pactmere.chitmark.com/docs/security)
- [Recovery](https://pactmere.chitmark.com/docs/recovery)
