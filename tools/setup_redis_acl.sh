#!/usr/bin/env bash
# Creates the ACL users used by the shared cache. Run after every Redis/Memurai start (ACLs are not persisted).
# Passwords come from local.env; missing ones are generated and appended.
set -euo pipefail
cd "$(dirname "$0")/.."
CLI=${REDIS_CLI:-/c/tools/memurai/Memurai/memurai-cli.exe}
gen() { python -I -c "import secrets;print(secrets.token_urlsafe(24))"; }
for v in REDIS_ADMIN_PASSWORD REDIS_RW_PASSWORD REDIS_RO_PASSWORD; do
  grep -q "^$v=" local.env || echo "$v=$(gen)" >> local.env
done
grep -q '^REDIS_RW_USER=' local.env || echo "REDIS_RW_USER=mmc_rw" >> local.env
grep -q '^REDIS_RO_USER=' local.env || echo "REDIS_RO_USER=mmc_ro" >> local.env
set -a; source local.env; set +a

# Before the first run the default user has no password; afterwards it needs the admin password.
if "$CLI" ping 2>/dev/null | grep -q PONG; then AUTH=(); else AUTH=(--user default --pass "$REDIS_ADMIN_PASSWORD" --no-auth-warning); fi
r() { "$CLI" "${AUTH[@]}" "$@"; }

# cache manager clients: read/write mmc:* keys and run the cache scripts; no admin or keyspace-wide commands
r ACL SETUSER mmc_rw reset on ">$REDIS_RW_PASSWORD" '~mmc:*' +@read +@write +evalsha +eval '+script|load' +ping -@dangerous >/dev/null
# dashboard viewers: read cached spans only
r ACL SETUSER mmc_ro reset on ">$REDIS_RO_PASSWORD" '~mmc:*' +get +mget +zrangebyscore +evalsha '+script|load' +ping >/dev/null
# lock the default user last
r ACL SETUSER default on ">$REDIS_ADMIN_PASSWORD" >/dev/null
"$CLI" --user default --pass "$REDIS_ADMIN_PASSWORD" --no-auth-warning ACL LIST | sed -E 's/#[0-9a-f]{64}/#<hash>/g'
