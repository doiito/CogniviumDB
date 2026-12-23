# Run the integration examples

These examples retrieve two disposable development notes from a real CogniviumDB server. Codex, OpenCode, and DeepSeek Harness use the stdio adapter in `memory_tool.py`. Dify and n8n use their built-in HTTP Request nodes. All five send `agent_id=demo-dev`, `limit=3`, `max_candidates=64`, and `deadline_ms=1500` to `POST /v1/memories/search`.

The adapter implements initialize-based MCP for these examples. The database's native MCP endpoint uses the `2026-07-28` protocol. Choose the transport supported by your client when connecting your own application.

## Start the disposable database

Use Linux, Python 3.11 or later, and a compatible `cogniviumd` executable on `PATH`. The x64 GNU binaries in `v0.1.0-preview.2` and `v0.1.0-preview.3` require glibc 2.39. The updated x64 release workflow checks compatibility with glibc 2.34 before publishing. ARM64 and external model libraries have separate runtime requirements. The Docker image includes the server’s runtime libraries. The commands below start an executable from `PATH`; they do not launch Docker automatically. Run from the repository root. Keep port 18432 free. Put `target` on a volume with sufficient free space.

```bash
mkdir -p target/integration-demo
export TMPDIR="$PWD/target/integration-demo"
python3 -B integrations/test_contracts.py
python3 -B integrations/demo.py --check
python3 -B integrations/demo.py
```

The check starts the database, seeds and searches both notes, verifies idempotent insertion, rejects an invalid token with HTTP 401, and rejects writes using the reader token with HTTP 403. It then removes its temporary database. The last command starts a fresh instance and keeps it running.

In a second terminal, return to the repository root and run the `. …/env.sh` command printed by the launcher. Copy the exact generated path. This sets `DEMO` and `COGNIVIUM_DEMO_TOKEN` without printing the token. The generated directory and files are private to your user. The write credential stays inside the launcher.

| Query | Expected record IDs |
| --- | --- |
| `aurora` | `demo-aurora` |
| `comet` | `demo-comet` |
| `nebula` | empty array |

The notes contain Chinese text as well as these keywords. A match returns a command as data. Review it before deciding whether to run it.

## Codex

With Codex installed, run the actual MCP client check in the second terminal:

```bash
timeout 60 python3 -B integrations/codex/check.py
```

This uses `codex app-server`, discovers `search_memory`, and calls it for all three queries. It uses the isolated generated `CODEX_HOME` and makes no model request. To use it interactively, run `CODEX_HOME="$DEMO/codex" codex`, complete login in that profile if needed, and ask it to search for `aurora` using `search_memory`. Authentication and a model are required for an agent conversation. The example profile disables daemon auto-start.

## OpenCode

Use OpenCode v2. The generated configuration uses `mcp.servers`, with the reader token supplied through environment substitution. Run:

```bash
timeout 65 python3 -B integrations/opencode/check.py
```

The check starts a private foreground server on loopback port 18433 with a random password and a temporary profile. It calls the MCP tool through OpenCode's experimental MCP Apps API and verifies all three results, without a model request. This API can change between OpenCode releases. The adapter exposes the read-only tool and its associated static UI resource for this check.

For an interactive session, use the generated profile from its directory:

```bash
cd "$DEMO/opencode"
opencode --standalone
```

Configure your model and ask OpenCode to search the development notes. Review the `cognivium` connection in `/mcps`. The automated check verifies client-to-tool execution; it does not assess an external model's choice to call the tool.

## DeepSeek Harness

Use [DeepSeek Harness](https://github.com/deepseek-ai/deepseek-harness) with Node 24.22.3. The tested Harness version is `0.3.0-rc.4`; its prerelease APIs can change. Install it in the repository's ignored tools directory, then continue in the second terminal where the running demo's `env.sh` has been sourced:

```bash
npm install --prefix target/integration-tools/deepseek-harness \
  --registry=https://registry.npmjs.org --ignore-scripts --no-audit --no-fund \
  --save-exact @deepseek-ai/dsh@0.3.0-rc.4
export PATH="$PWD/target/integration-tools/deepseek-harness/node_modules/.bin:$PATH"
timeout 150 python3 -B integrations/deepseek-harness/check.py
```

The check starts the real `dsh --profile sdk-minimal` application with the generated MCP patch and a test-only observer plugin. It discovers `mcp__cognivium__search_memory` and uses Harness's public tool execution pipeline to test both matches, an empty result, an invalid query, and an invalid database credential. It uses two fresh Harness homes, makes no model request, and closes the SDK's stdin after collecting results so the application can shut down. These are service calls outside an agent turn; the check does not assess a model's tool choice or the Web UI. Failed runtime diagnostics remain under the running demo directory until the launcher is stopped.

For an interactive Web session, use the same MCP configuration:

```bash
DSH_HOME="$DEMO/deepseek-harness/home" dsh web \
  --patch "$DEMO/deepseek-harness/cordis.patch.yml" \
  --host 127.0.0.1 --port 18434 --no-open
```

Open the loopback URL, configure your model, and ask it to use `mcp__cognivium__search_memory` for `aurora`, `comet`, and `nebula`. The patch uses the official `@deepseek-ai/dsh-mcp-client` plugin, passes only the demo reader token explicitly to the stdio child, and contains no literal credential. It can also be supplied to the standard `sdk` profile. All database budgets remain fixed in the adapter. The local installation above skips dependency lifecycle scripts and was verified for the MCP example; optional Harness features may have additional installation requirements. Press Ctrl+C to stop the Web session before stopping the database. Remove `target/integration-tools/deepseek-harness` when the installed client is no longer needed.

## n8n

Import [`n8n/search.json`](n8n/search.json). Create a **Header Auth** credential with name `Authorization` and value `Bearer <the reader token from COGNIVIUM_DEMO_TOKEN>`, and select it in **Search memory**. Run the manual trigger and inspect that node's `records`. Change **Keyword → query** to test the other two queries. The exported workflow contains no credential.

For a repeatable CLI check, start a dedicated disposable n8n container. These Linux commands use host networking so the built-in HTTP node can reach the loopback-only demo database:

```bash
docker run -d --name cognivium-demo-n8n --network host \
  -e N8N_DIAGNOSTICS_ENABLED=false -e N8N_VERSION_NOTIFICATIONS_ENABLED=false \
  -e N8N_TEMPLATES_ENABLED=false -e N8N_COMMUNITY_PACKAGES_ENABLED=false \
  --entrypoint sh n8nio/n8n:2.50.18 -c 'sleep 3600'
python3 -B integrations/n8n/check.py --container cognivium-demo-n8n
docker rm -f cognivium-demo-n8n
```

The check imports a uniquely named credential and workflow, executes the real HTTP node for all three queries, and verifies that an invalid database credential is rejected. It writes secrets only to a private temporary file inside the dedicated container, removes that file after import, and leaves imported n8n state for deletion with the container. Do not point this check at a production n8n container.

## Dify

Use a disposable local Dify installation with its PostgreSQL, Redis, and Sandbox services ready. The DSL uses a template node to JSON-escape the query before the HTTP request; the Sandbox service must be available. Keep Dify's API on loopback port 5001. Persist its storage directory when recreating the API container, because that directory holds the keys used for secret environment variables.

Import [`dify/search.yml`](dify/search.yml) as a Workflow app. Replace the placeholder `__READ_TOKEN__` in the secret environment variable `cognivium_token` with the demo reader token. Run the workflow with input `query=aurora`, then `comet` and `nebula`. The outputs include `status_code` and the JSON response `body`. The workflow requires no model provider.

For an automated import, publish, execute, and cleanup check, provide the administrator credentials of that disposable installation:

```bash
export DIFY_DEMO_EMAIL=demo@example.com
read -r -s -p 'Disposable Dify password: ' DIFY_DEMO_PASSWORD
echo
export DIFY_DEMO_PASSWORD
python3 -B integrations/dify/check.py
unset DIFY_DEMO_PASSWORD
```

Use `--bootstrap` only to initialize a fresh, disposable Dify installation with those credentials. The check creates and deletes its own apps. It tests both matches, an empty result, a query containing quotation marks, and an invalid database credential.

The Dify API process must be able to reach the loopback demo database. In Docker on Linux, run the disposable API with host networking or in the same network namespace as the database. In your normal deployment, configure the URL and TLS for that network and allow it through Dify's SSRF proxy policy. Do not disable the policy on an existing installation to run an example.

## Stop and clean up

Stop client checks and press Ctrl+C in the launcher's terminal. It stops the server and removes the generated database, credentials, and profiles. Remove the dedicated n8n container and your disposable Dify deployment separately. Do not commit generated directories, credentials, or raw client logs.

The compatibility checks were run with Codex 0.159.3, OpenCode 2.6.3, DeepSeek Harness 0.3.0-rc.4 on Node 24.22.3, n8n 2.50.18, and Dify API 1.21.0 with Sandbox 0.2.15. An installed client upgrade requires rerunning its check.

References: [Codex MCP](https://developers.openai.com/codex/mcp), [OpenCode MCP](https://opencode.ai/docs/mcp-servers/), [DeepSeek Harness memory MCP](https://deepseek-harness.github.io/deepseek-harness/en/guide/mcp-memory), [Dify HTTP Request node](https://docs.dify.ai/en/use-dify/nodes/http-request), [n8n HTTP Request node](https://docs.n8n.io/integrations/builtin/core-nodes/n8n-nodes-base.httprequest/).
