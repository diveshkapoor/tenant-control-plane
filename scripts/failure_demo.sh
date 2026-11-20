#!/usr/bin/env bash
# The failure path, reproduced by restarting the worker with different arguments.
#
# Shows:  provisioning -> failed  (a deploy that fails)
#         failed -> destroying -> destroyed  (a failed tenant is still removable)
#
#   make demo-failure     (or)    ./scripts/failure_demo.sh

source "$(dirname "$0")/_common.sh"

require_api
SLUG="$(unique_slug doomed)"

step "restarting the worker with --fail-rate=1 so every task fails"
note "behaviour is fixed at process start, so a scenario is a restart, not a flag flip"
note "WORKER_FAIL_RATE=1 docker compose up -d --force-recreate worker"
WORKER_FAIL_RATE=1 docker compose up -d --force-recreate worker >/dev/null
sleep 3

step "POST /v1/tenants -- create a tenant that is going to fail"
CREATED="$(api POST /v1/tenants "{\"slug\":\"$SLUG\",\"name\":\"Doomed Tenant\"}")"
echo "$CREATED" | pretty
TENANT_ID="$(echo "$CREATED" | jsonpath id)"

step "waiting for the deploy task to fail"
await_status "$TENANT_ID" failed

step "the task records why it failed"
api GET "/v1/tenants/$TENANT_ID/tasks" | pretty

step "a failed tenant cannot be updated"
note "update is only permitted from 'active'"
api PATCH "/v1/tenants/$TENANT_ID" '{"version":2,"name":"Nope"}' | pretty

step "but it can still be destroyed -- failed -> destroying is a legal transition"
note "restoring a healthy worker first, so the destroy actually completes"
docker compose up -d --force-recreate worker >/dev/null
sleep 3
api DELETE "/v1/tenants/$TENANT_ID" | pretty

step "waiting for the destroy task to finish"
await_status "$TENANT_ID" destroyed

printf '\n%sdone -- failed is reachable from provisioning, and recoverable from%s\n' "$GREEN" "$RESET"
printf '%sthe worker is back to its default settings%s\n\n' "$DIM" "$RESET"
