#!/usr/bin/env python3
"""Publish a task-progress update straight onto the broker, bypassing the worker.

This is how the negative delivery scenarios are reproduced by hand: replay an
update, deliver one out of order, invent one for a task that does not exist, or
send outright garbage. It talks to RabbitMQ's own management HTTP API, so there
is nothing to install -- standard library only.

    # replay a 'done' that has already been applied -> ignored, nothing changes
    python3 scripts/publish_update.py --task-id "$TASK" --tenant-id "$TENANT" \
        --status done --count 2

    # a late 'in_progress' arriving after the task finished -> must not regress
    python3 scripts/publish_update.py --task-id "$TASK" --tenant-id "$TENANT" \
        --status in_progress

    # a poison message -> dead-lettered, consumer survives
    python3 scripts/publish_update.py --garbage

    # an update for a task that does not exist -> dead-lettered
    python3 scripts/publish_update.py --unknown-task

Environment:
    RABBITMQ_MANAGEMENT_URL   default http://localhost:15672
    RABBITMQ_USER             default guest
    RABBITMQ_PASSWORD         default guest
    RABBITMQ_VHOST            default /
"""

from __future__ import annotations

import argparse
import base64
import json
import os
import sys
import urllib.error
import urllib.parse
import urllib.request
import uuid
from datetime import UTC, datetime

# Must match contracts.topology.
PROGRESS_EXCHANGE = "control-plane.task-updates"
PROGRESS_ROUTING_KEY = "task.progress"

# Must match contracts.messages._UPDATE_NAMESPACE. Duplicated here on purpose:
# this script stands in for an external client poking the broker, so it derives
# the key from the published contract rather than importing our code.
UPDATE_NAMESPACE = uuid.uuid5(uuid.NAMESPACE_URL, "https://control-plane.local/task-updates")

MANAGEMENT_URL = os.environ.get("RABBITMQ_MANAGEMENT_URL", "http://localhost:15672").rstrip("/")
USER = os.environ.get("RABBITMQ_USER", "guest")
PASSWORD = os.environ.get("RABBITMQ_PASSWORD", "guest")
VHOST = os.environ.get("RABBITMQ_VHOST", "/")


def derive_update_id(task_id: str, status: str) -> str:
    """The same deterministic key the worker would have used.

    Publishing with this id is what makes a replay a *replay* rather than a new
    update -- the control plane recognises it as already applied.
    """
    return str(uuid.uuid5(UPDATE_NAMESPACE, f"{task_id}:{status}"))


def iso_ms(moment: datetime) -> str:
    return f"{moment.astimezone(UTC):%Y-%m-%dT%H:%M:%S}.{moment.microsecond // 1000:03d}Z"


def publish(payload: str) -> None:
    """POST one message to the exchange via the management API."""
    url = f"{MANAGEMENT_URL}/api/exchanges/{urllib.parse.quote(VHOST, safe='')}/{PROGRESS_EXCHANGE}/publish"
    body = json.dumps(
        {
            "properties": {"content_type": "application/json", "delivery_mode": 2},
            "routing_key": PROGRESS_ROUTING_KEY,
            "payload": payload,
            "payload_encoding": "string",
        }
    ).encode()

    credentials = base64.b64encode(f"{USER}:{PASSWORD}".encode()).decode()
    request = urllib.request.Request(  # noqa: S310 - fixed http URL from configuration
        url,
        data=body,
        method="POST",
        headers={"Content-Type": "application/json", "Authorization": f"Basic {credentials}"},
    )

    try:
        with urllib.request.urlopen(request, timeout=15) as response:  # noqa: S310
            result = json.loads(response.read())
    except urllib.error.HTTPError as error:
        sys.exit(f"the broker refused the publish: HTTP {error.code} {error.read().decode()}")
    except urllib.error.URLError as error:
        sys.exit(
            f"could not reach the RabbitMQ management API at {MANAGEMENT_URL} ({error.reason}).\n"
            "Is the stack up? `make up`"
        )

    if not result.get("routed"):
        sys.exit(
            "the broker accepted the message but routed it nowhere -- check that "
            f"the exchange {PROGRESS_EXCHANGE!r} exists and the control plane has booted"
        )


def main() -> int:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("--task-id", help="The task the update refers to.")
    parser.add_argument("--tenant-id", help="The task's tenant (informational in the message).")
    parser.add_argument(
        "--status",
        choices=["in_progress", "done", "failed"],
        default="done",
        help="The status being reported.",
    )
    parser.add_argument(
        "--count",
        type=int,
        default=1,
        help="Publish the identical message this many times, to exercise deduplication.",
    )
    parser.add_argument(
        "--update-id",
        help=(
            "Override the idempotency key. Use a fresh UUID to prove the key is "
            "what deduplicates, rather than the payload."
        ),
    )
    parser.add_argument(
        "--schema-version",
        type=int,
        default=1,
        help="Send an unsupported version to see it refused rather than guessed at.",
    )
    parser.add_argument(
        "--unknown-task",
        action="store_true",
        help="Report on a randomly generated task id that cannot exist.",
    )
    parser.add_argument(
        "--garbage",
        action="store_true",
        help="Publish a body that is not valid JSON at all (a poison message).",
    )
    args = parser.parse_args()

    if args.garbage:
        publish("this is not valid json {{{")
        print("published 1 malformed message")
        print("expect: dead-lettered on control-plane.task-updates.dlq, consumer still serving")
        return 0

    task_id = args.task_id
    tenant_id = args.tenant_id
    if args.unknown_task:
        task_id = task_id or str(uuid.uuid4())
        tenant_id = tenant_id or str(uuid.uuid4())
    if not task_id or not tenant_id:
        parser.error("--task-id and --tenant-id are required unless --unknown-task or --garbage")

    update_id = args.update_id or derive_update_id(task_id, args.status)
    payload = json.dumps(
        {
            "schema_version": args.schema_version,
            "event_type": "task.progress",
            "update_id": update_id,
            "task_id": task_id,
            "tenant_id": tenant_id,
            "status": args.status,
            "occurred_at": iso_ms(datetime.now(UTC)),
            **(
                {"error": {"code": "injected_by_hand", "message": "published by a script"}}
                if args.status == "failed"
                else {}
            ),
        }
    )

    for _ in range(args.count):
        publish(payload)

    print(f"published {args.count} x {args.status} for task {task_id}")
    print(f"  update_id {update_id}")
    if args.count > 1:
        print("expect: the first delivery is applied, the rest are recognised as duplicates")
    return 0


if __name__ == "__main__":
    sys.exit(main())
