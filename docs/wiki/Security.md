# Security

[Home](index.md) · Previous: [Constraints, Triggers and Procedures](Constraints-Triggers-Procedures.md) · Next: [CLI and Shell](CLI-and-Shell.md)

All examples on this page run in order in one Python session.

## The idea: principals

Code that uses `DatabaseEngine` directly is trusted: no policy applies to it. To apply policies, run a block of code **as** a principal. A principal is a user name plus a set of roles.

```python
from engine.database_engine import DatabaseEngine
from services.data_plane.optional.security.context import Principal

db = DatabaseEngine(enable_security=True, enable_admin=True)
db.create_table("staff", {"id": int, "owner": str, "email": str, "salary": int})
db.insert_batch("staff", [
    {"id": 1, "owner": "alice", "email": "alice@example.com", "salary": 100},
    {"id": 2, "owner": "bob",   "email": "bob@example.com",   "salary": 200},
])
```

## Row-level security

A row-level security (RLS) policy decides which rows a principal can see and change.

```python
# Each user sees only the rows whose 'owner' column equals their user name
db.security_add_rls_policy("staff", "own_rows", column="owner", match="user")

with db.as_user(Principal("alice", {"analyst"})):
    print([r["id"] for r in db.select("staff")])   # [1]

with db.as_user("bob", roles={"analyst"}):
    print([r["id"] for r in db.select("staff")])   # [2]
```

`match` can be `'user'`, `'tenant'` (the principal's tenant attribute) or `'attr:x'` (any attribute `x`). A principal with the `admin` role bypasses RLS.

An UPDATE or DELETE by a plain user touches only the rows that SELECT would show.

## Column masking

A column policy hides or masks a column for everyone except the roles you allow.

```python
db.security_add_column_policy("staff", "salary", masking_type="FULL", allowed_roles={"hr"})
db.security_add_column_policy("staff", "email", masking_type="EMAIL", allowed_roles={"hr"})

with db.as_user("alice", roles={"analyst"}):
    print(db.select("staff"))
# [{'id': 1, 'owner': 'alice', 'email': 'a***@***.com', 'salary': '***'}]

with db.as_user("bob", roles={"hr"}):
    print(db.select("staff"))
# [{'id': 2, 'owner': 'bob', 'email': 'bob@example.com', 'salary': 200}]
```

Masking types: `FULL`, `PARTIAL`, `HASH`, `NULL`, `REDACT`, `EMAIL`, `PHONE`, `SSN`, `NONE`.

SQL that reads a masked column in a WHERE or SET clause raises `PermissionError`, so a user cannot guess a hidden value by filtering on it.

## Users and passwords

```python
db.user_create("carol", "S3cure-pass-word!")
print(db.user_authenticate("carol", "S3cure-pass-word!"))   # True
print(db.user_authenticate("carol", "wrong"))               # False
```

Passwords are stored as PBKDF2 hashes. The network protocol uses SCRAM-SHA-256.

## Grants

```python
from services.data_plane.optional.admin.interface import Privilege, ObjectType

db.acl_grant({Privilege.SELECT}, ObjectType.TABLE, "staff", "carol")
print(db.acl_has_permission("carol", ObjectType.TABLE, "staff", Privilege.SELECT))   # True
print(db.acl_has_permission("carol", ObjectType.TABLE, "staff", Privilege.DELETE))   # False
```

Roles: `role_create(name)`, `role_grant(role, user)`, `role_revoke(role, user)`.

## Audit log

Security events are written to an audit log. Each entry is chained to the one before with an HMAC, so tampering can be detected.

```python
print(db.audit_verify()["ok"])   # True
db.close()
```

`audit_query(user_id=..., actions=[...], limit=100)` returns events, newest first. On file storage the log is `<data_dir>/audit.log`.

## Checklist for a shared deployment

- Give the HTTP gateway a bearer token of at least 32 characters (`DB_GATEWAY_TOKEN`). See [HTTP Gateway and Web UI](HTTP-Gateway-and-Web-UI.md).
- The gateway, the CLI and replication send plaintext. Use them only on a trusted network or behind a TLS proxy.
- Never commit `db.conf`, `audit.log*` or `*backup_hmac.key`. The repository's `.gitignore` already excludes them.
- Backups are HMAC-signed; `backup_verify` checks the signature. See [Operations](Operations.md).

Practise: [Lab 8](Practice-Labs.md#lab-8-a-multi-tenant-table).
