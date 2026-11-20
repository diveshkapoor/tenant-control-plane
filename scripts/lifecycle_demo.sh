#!/usr/bin/env bash
# Walks one tenant through its entire lifecycle against the running stack, with
# no manual steps: the worker drives every transition.
#
#   provisioning -> active -> updating -> active -> destroying -> destroyed
#
#   make demo          (or)   ./scripts/lifecycle_demo.sh

source "$(dirname "$0")/_common.sh"

require_api
SLUG="$(unique_slug acme)"

step "POST /v1/tenants -- create the tenant"
note "the tenant and its deploy task are written in one transaction; the event"
note "is published only after that transaction commits"
CREATED="$(api POST /v1/tenants "{\"slug\":\"$SLUG\",\"name\":\"Acme Production\"}")"
echo "$CREATED" | pretty
TENANT_ID="$(echo "$CREATED" | jsonpath id)"
TASK_ID="$(echo "$CREATED" | jsonpath current_task_id)"

step "GET /v1/tasks/$TASK_ID -- the deploy task, as published to the worker"
api GET "/v1/tasks/$TASK_ID" | pretty

step "waiting for the worker to provision it"
note "the worker reports in_progress, then done; the control plane applies both"
await_status "$TENANT_ID" active

step "GET /v1/tenants/$TENANT_ID -- now active, version bumped by the worker"
ACTIVE="$(api GET "/v1/tenants/$TENANT_ID")"
echo "$ACTIVE" | pretty
VERSION="$(echo "$ACTIVE" | jsonpath version)"

step "PATCH /v1/tenants/$TENANT_ID -- rename it, passing version $VERSION"
note "the version is the optimistic-locking token; a stale one is rejected"
api PATCH "/v1/tenants/$TENANT_ID" "{\"version\":$VERSION,\"name\":\"Acme Renamed\"}" | pretty

step "a second PATCH while the first is still in flight is refused"
note "the tenant is 'updating', and update is only permitted from 'active'"
api PATCH "/v1/tenants/$TENANT_ID" "{\"version\":$((VERSION + 1)),\"name\":\"Too Soon\"}" | pretty

step "waiting for the update task to finish"
await_status "$TENANT_ID" active

step "DELETE /v1/tenants/$TENANT_ID -- 202, because nothing is deleted yet"
note "the tenant moves to 'destroying' and still exists until the worker finishes"
api DELETE "/v1/tenants/$TENANT_ID" | pretty

step "waiting for the destroy task to finish"
await_status "$TENANT_ID" destroyed

step "GET /v1/tenants/$TENANT_ID/tasks -- the whole history, newest first"
api GET "/v1/tenants/$TENANT_ID/tasks" | pretty

step "the slug stays reserved, even though the tenant is destroyed"
api POST /v1/tenants "{\"slug\":\"$SLUG\",\"name\":\"Reuse Attempt\"}" | pretty

printf '\n%sdone -- one tenant, six versions, three tasks, no manual steps%s\n\n' "$GREEN" "$RESET"
