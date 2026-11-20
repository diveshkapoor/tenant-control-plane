#!/usr/bin/env bash
# At-least-once delivery, reproduced by publishing messages straight onto the
# broker with RabbitMQ's own HTTP API -- no worker involved.
#
# Shows:  a replayed update changes nothing
#         a stale update does not regress a finished task
#         an update for an unknown task is dead-lettered
#         a malformed message is dead-lettered and the consumer keeps running
#
#   make demo-redelivery     (or)    ./scripts/redelivery_demo.sh

source "$(dirname "$0")/_common.sh"

PUBLISH="python3 $(dirname "$0")/publish_update.py"
DLQ_URL="${RABBITMQ_MANAGEMENT_URL:-http://localhost:15672}/api/queues/%2F/control-plane.task-updates.dlq"
RABBITMQ_USER="${RABBITMQ_USER:-guest}"
RABBITMQ_PASSWORD="${RABBITMQ_PASSWORD:-guest}"

dlq_depth() {
  curl -sS -u "$RABBITMQ_USER:$RABBITMQ_PASSWORD" "$DLQ_URL" | jsonpath messages
}

# RabbitMQ's management plugin aggregates queue statistics on an interval
# (5 seconds by default), so a fixed sleep after publishing reads a stale count.
# Poll instead.
await_dlq_depth() {
  local want="$1" attempts="${2:-40}" depth=0
  for _ in $(seq 1 "$attempts"); do
    depth="$(dlq_depth)"
    if (( depth >= want )); then
      return 0
    fi
    sleep 0.5
  done
  return 1
}

require_api
SLUG="$(unique_slug replay)"

step "create a tenant and let the worker take it all the way to active"
CREATED="$(api POST /v1/tenants "{\"slug\":\"$SLUG\",\"name\":\"Replay Target\"}")"
TENANT_ID="$(echo "$CREATED" | jsonpath id)"
TASK_ID="$(echo "$CREATED" | jsonpath current_task_id)"
await_status "$TENANT_ID" active

BEFORE="$(api GET "/v1/tenants/$TENANT_ID")"
echo "$BEFORE" | pretty
BEFORE_VERSION="$(echo "$BEFORE" | jsonpath version)"

step "1. replay the 'done' update three times, straight onto the broker"
note "the update_id is derived from (task_id, status), so all three carry the"
note "same idempotency key -- the first was already applied, these change nothing"
$PUBLISH --task-id "$TASK_ID" --tenant-id "$TENANT_ID" --status done --count 3
sleep 2

step "2. deliver a stale 'in_progress' after the task has already finished"
note "a forward-only state machine refuses to move the task backwards"
$PUBLISH --task-id "$TASK_ID" --tenant-id "$TENANT_ID" --status in_progress
sleep 2

step "3. deliver a 'failed' for the task that already succeeded"
note "done and failed are both terminal; neither may overwrite the other"
$PUBLISH --task-id "$TASK_ID" --tenant-id "$TENANT_ID" --status failed
sleep 2

step "the tenant and the task are byte-for-byte unchanged"
AFTER="$(api GET "/v1/tenants/$TENANT_ID")"
echo "$AFTER" | pretty
AFTER_VERSION="$(echo "$AFTER" | jsonpath version)"
if [[ "$BEFORE_VERSION" == "$AFTER_VERSION" ]]; then
  good "version is still $AFTER_VERSION -- five stray messages, zero mutations"
else
  bad "version moved from $BEFORE_VERSION to $AFTER_VERSION; state regressed"
  exit 1
fi
api GET "/v1/tasks/$TASK_ID" | pretty

DLQ_BEFORE="$(dlq_depth)"
note "dead-letter queue currently holds $DLQ_BEFORE message(s)"

step "4. an update for a task that does not exist"
note "the task is committed before the event is published, so a real worker can"
note "only ever report on a task that exists -- this one is parked for a human"
$PUBLISH --unknown-task --status done

step "5. a message that is not even JSON"
note "retrying a poison message cannot help, so it is rejected immediately"
$PUBLISH --garbage

step "both landed on the dead-letter queue instead of killing the consumer"
if await_dlq_depth $((DLQ_BEFORE + 2)); then
  good "dead-letter queue now holds $(dlq_depth) message(s) -- parked, not requeued"
else
  bad "expected two more messages on the dead-letter queue, saw $(dlq_depth)"
  exit 1
fi

step "and the control plane is still serving"
api GET /healthz | pretty
api POST /v1/tenants "{\"slug\":\"$(unique_slug still-ok)\",\"name\":\"Still Working\"}" | pretty

printf '\n%sdone -- idempotent, order-tolerant, and resilient to poison messages%s\n\n' "$GREEN" "$RESET"
