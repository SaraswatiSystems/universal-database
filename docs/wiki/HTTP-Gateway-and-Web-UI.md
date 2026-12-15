# HTTP Gateway and Web UI

[Home](index.md) · Previous: [CLI and Shell](CLI-and-Shell.md) · Next: [Operations](Operations.md)

The gateway lets any language talk to the database with JSON over HTTP, and it serves the browser UI.

> The gateway sends plaintext HTTP and is meant for development. Use it on your own machine or on a trusted network. Put a TLS proxy in front of it for anything else.

## Start the server

```bash
# Make a token (at least 32 characters) and start the server
export DB_GATEWAY_TOKEN=$(python3 -c 'import secrets; print(secrets.token_urlsafe(32))')
python3 main.py --storage-type file --data-dir ./data serve --port 8080
```

- The default bind address is `127.0.0.1`.
- Without a token the server only agrees to listen on the local machine, and requests run as the trusted caller with no policy.
- To listen on another address you must set a token: `serve --host 0.0.0.0`. Add extra allowed `Host` header values with `--allowed-hosts`.

Check it:

```bash
curl http://127.0.0.1:8080/health
# {"status": "ok", "uptime_seconds": 3.83, "draining": false}
```

## Call the API

Every request except `GET /health` needs the header `Authorization: Bearer <token>`. Bodies are JSON.

```bash
AUTH="Authorization: Bearer $DB_GATEWAY_TOKEN"

# Create a table
curl -X POST -H "$AUTH" http://127.0.0.1:8080/tables \
     -d '{"name": "users", "schema": {"id": "int", "name": "str"}}'

# Insert a row
curl -X POST -H "$AUTH" http://127.0.0.1:8080/insert \
     -d '{"table": "users", "record": {"id": 1, "name": "Alice"}}'

# Run SQL with parameters
curl -X POST -H "$AUTH" http://127.0.0.1:8080/sql \
     -d '{"query": "SELECT * FROM users WHERE id = ?", "params": [1]}'
# {"rows": [{"id": 1, "name": "Alice"}]}

# List tables
curl -H "$AUTH" http://127.0.0.1:8080/tables
# {"tables": ["users"]}
```

## Core endpoints

| Method and path | Body | Response |
|---|---|---|
| `GET /health` | | `{"status": "ok", ...}` |
| `GET /tables` | | `{"tables": [...]}` |
| `POST /tables` | `{"name", "schema"}` | `{"status": "ok"}` |
| `POST /insert` | `{"table", "record"}` | `{"status": "ok"}` |
| `POST /select` | `{"table", "query"}` | `{"rows": [...]}` |
| `POST /update` | `{"table", "query", "updates"}` | `{"updated": n}` |
| `POST /delete` | `{"table", "query"}` | `{"deleted": n}` |
| `POST /sql` | `{"query", "params"}` | `{"rows": [...]}` or a count |
| `POST /transaction/begin` | `{"isolation_level"}` (optional) | `{"txn_id", "session_id"}` |
| `POST /transaction/commit` | `{"txn_id"}` | `{"status": "ok"}` |
| `POST /transaction/rollback` | `{"txn_id"}` | `{"status": "ok"}` |

The gateway has many more routes for the column store, time-series, blobs, vectors and the Web UI. The full list is in the docstring at the top of [http_gateway.py](https://github.com/SaraswatiSystems/universal-database/blob/main/http_gateway.py).

## Transactions over HTTP

`/transaction/begin` returns a `txn_id` and a `session_id`. Send the `txn_id` in the body of each request in the transaction, and send the session id in the `X-Txn-Session` header. A request with a `txn_id` but the wrong session gets `403`.

```bash
curl -X POST -H "$AUTH" http://127.0.0.1:8080/transaction/begin -d '{}'
# {"txn_id": "txn_1", "session_id": "..."}

curl -X POST -H "$AUTH" -H "X-Txn-Session: <session_id>" http://127.0.0.1:8080/insert \
     -d '{"table": "users", "record": {"id": 2, "name": "Bob"}, "txn_id": "txn_1"}'

curl -X POST -H "$AUTH" -H "X-Txn-Session: <session_id>" http://127.0.0.1:8080/transaction/commit \
     -d '{"txn_id": "txn_1"}'
```

A transaction left idle too long is rolled back by the server.

## Status codes

| Code | Meaning |
|---|---|
| 200 | Success |
| 400 | Bad request: malformed JSON, a missing field, an unknown table, a constraint violation |
| 401 | Missing or wrong token |
| 403 | Permission denied, or the wrong transaction session |
| 409 | Lock timeout or deadlock; retry the transaction |
| 413 | Body larger than the limit (10 MB by default) |
| 429 | Too many open transactions |
| 500 | Internal error; the body has an `error_id` to find in the server log |

## Web UI

Open this address in a browser while the server runs:

```text
http://127.0.0.1:8080/ui/
```

The UI asks for the bearer token, then gives you a SQL editor, a table browser, a query builder, charts and admin views (data quality, usage, observability). Its files are in [ui/](https://github.com/SaraswatiSystems/universal-database/tree/main/ui); it is plain HTML, CSS and JavaScript with no build step.

## Per-user access

When you embed the gateway in your own program, you can map each token to a principal (`token_principals={token: Principal(...)}`), so that row-level security and masking apply to each caller. See [Security](Security.md).

Next: [Operations](Operations.md).
