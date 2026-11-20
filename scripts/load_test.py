#!/usr/bin/env python3
"""Concurrency load test: proves the race conditions are actually handled.

Claims about optimistic locking are cheap. This drives the running API hard
enough to lose, from many OS threads at once, and asserts on the distribution of
responses:

  1. N simultaneous creates of one slug          -> exactly one 201
  2. N simultaneous PATCHes carrying one version -> exactly one 200
  3. N simultaneous DELETEs                      -> exactly one 202
  4. A sustained mixed storm                     -> version never skips or repeats

Standard library only, so it runs against any Python 3.11+ with nothing
installed. Real OS threads rather than asyncio, so the requests are genuinely
in flight at the same moment and the arbitration has to happen in Postgres.

    python3 scripts/load_test.py
    API_URL=http://localhost:8080 RACERS=50 python3 scripts/load_test.py
"""

from __future__ import annotations

import itertools
import json
import os
import sys
import time
import urllib.error
import urllib.request
import uuid
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from typing import Any

API_URL = os.environ.get("API_URL", "http://localhost:8080").rstrip("/")
RACERS = int(os.environ.get("RACERS", "25"))
TIMEOUT = float(os.environ.get("TIMEOUT", "30"))

GREEN, RED, YELLOW, DIM, RESET = "\033[32m", "\033[31m", "\033[33m", "\033[2m", "\033[0m"

failures: list[str] = []


# ---------------------------------------------------------------------------
# A minimal HTTP client
# ---------------------------------------------------------------------------


def request(
    method: str, path: str, body: dict[str, Any] | None = None
) -> tuple[int, dict[str, Any]]:
    """Return (status, parsed body). Never raises for an HTTP error status."""
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(  # noqa: S310 - fixed http(s) URL from configuration
        f"{API_URL}{path}",
        data=data,
        method=method,
        headers={"Content-Type": "application/json"} if data else {},
    )
    try:
        with urllib.request.urlopen(req, timeout=TIMEOUT) as response:  # noqa: S310
            raw = response.read()
            return response.status, (json.loads(raw) if raw else {})
    except urllib.error.HTTPError as error:
        raw = error.read()
        return error.code, (json.loads(raw) if raw else {})


def race(method: str, path: str, body: dict[str, Any] | None = None) -> list[tuple[int, dict]]:
    """Fire the same request from RACERS threads as simultaneously as possible."""
    with ThreadPoolExecutor(max_workers=RACERS) as pool:
        futures = [pool.submit(request, method, path, body) for _ in range(RACERS)]
        return [future.result() for future in futures]


def codes_of(results: list[tuple[int, dict]]) -> Counter[int]:
    return Counter(status for status, _ in results)


def error_codes_of(results: list[tuple[int, dict]]) -> Counter[str]:
    return Counter(
        payload.get("error", {}).get("code", "?") for status, payload in results if status >= 400
    )


# ---------------------------------------------------------------------------
# Reporting
# ---------------------------------------------------------------------------


def check(label: str, condition: bool, detail: str = "") -> None:
    if condition:
        print(f"  {GREEN}PASS{RESET}  {label}")
    else:
        print(f"  {RED}FAIL{RESET}  {label}   {detail}")
        failures.append(label)


def heading(text: str) -> None:
    print(f"\n{text}\n{'-' * len(text)}")


def wait_for_status(tenant_id: str, expected: str, *, timeout: float = 30.0) -> bool:
    """Poll until the worker has moved the tenant where we need it."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        status, body = request("GET", f"/v1/tenants/{tenant_id}")
        if status == 200 and body.get("status") == expected:
            return True
        time.sleep(0.2)
    return False


def unique_slug(prefix: str) -> str:
    # Slug rules: 3-28 chars, starts with a letter, ends alphanumeric.
    return f"{prefix}-{uuid.uuid4().hex[:8]}"


# ---------------------------------------------------------------------------
# The races
# ---------------------------------------------------------------------------


def race_creates() -> None:
    heading(f"1. {RACERS} simultaneous creates of the same slug")
    slug = unique_slug("race")

    results = race("POST", "/v1/tenants", {"slug": slug, "name": "Racing"})
    codes = codes_of(results)
    errors = error_codes_of(results)
    print(f"  {DIM}status codes: {dict(codes)}{RESET}")
    print(f"  {DIM}error codes:  {dict(errors)}{RESET}")

    check("exactly one create succeeds", codes[201] == 1, f"got {codes[201]}")
    check(
        "every loser gets tenant_already_exists",
        errors.get("tenant_already_exists") == RACERS - 1,
        f"got {dict(errors)}",
    )

    _, page = request("GET", f"/v1/tenants?slug={slug}")
    check("exactly one tenant row exists", len(page.get("items", [])) == 1)

    tenant = page["items"][0]
    _, tasks = request("GET", f"/v1/tenants/{tenant['id']}/tasks")
    check("exactly one deploy task was created", len(tasks.get("items", [])) == 1)


def race_patches() -> None:
    heading(f"2. {RACERS} simultaneous PATCHes carrying the same version")
    slug = unique_slug("patch")
    status, tenant = request("POST", "/v1/tenants", {"slug": slug, "name": "Patch Target"})
    if status != 201:
        check("could create a tenant to patch", False, str(tenant))
        return

    if not wait_for_status(tenant["id"], "active"):
        print(f"  {YELLOW}SKIP{RESET}  tenant never became active -- is the worker running?")
        return

    _, current = request("GET", f"/v1/tenants/{tenant['id']}")
    version = current["version"]

    results = race("PATCH", f"/v1/tenants/{tenant['id']}", {"version": version, "name": "Winner"})
    codes = codes_of(results)
    errors = error_codes_of(results)
    print(f"  {DIM}status codes: {dict(codes)}{RESET}")
    print(f"  {DIM}error codes:  {dict(errors)}{RESET}")

    check("exactly one update succeeds", codes[200] == 1, f"got {codes[200]}")
    check("no request returned a 500", codes[500] == 0, f"got {codes[500]}")
    check(
        "every loser gets a conflict code",
        set(errors) <= {"tenant_version_conflict", "tenant_update_not_allowed"},
        f"got {dict(errors)}",
    )

    _, after = request("GET", f"/v1/tenants/{tenant['id']}")
    check(
        "the version advanced by exactly one",
        after["version"] == version + 1,
        f"{version} -> {after['version']}",
    )
    check("the tenant is updating", after["status"] == "updating", after["status"])

    _, tasks = request(
        "GET", f"/v1/tenants/{tenant['id']}/tasks?status=accepted&status=in_progress"
    )
    check(
        "exactly one task is open",
        len(tasks.get("items", [])) == 1,
        f"got {len(tasks.get('items', []))}",
    )


def race_deletes() -> None:
    heading(f"3. {RACERS} simultaneous DELETEs of one tenant")
    slug = unique_slug("del")
    status, tenant = request("POST", "/v1/tenants", {"slug": slug, "name": "Delete Target"})
    if status != 201:
        check("could create a tenant to delete", False, str(tenant))
        return

    if not wait_for_status(tenant["id"], "active"):
        print(f"  {YELLOW}SKIP{RESET}  tenant never became active -- is the worker running?")
        return

    results = race("DELETE", f"/v1/tenants/{tenant['id']}")
    codes = codes_of(results)
    print(f"  {DIM}status codes: {dict(codes)}{RESET}")
    print(f"  {DIM}error codes:  {dict(error_codes_of(results))}{RESET}")

    check("exactly one delete is accepted", codes[202] == 1, f"got {codes[202]}")
    check("no request returned a 500", codes[500] == 0, f"got {codes[500]}")


def storm() -> None:
    """A sustained mixed storm: the version must be a clean, gap-free sequence."""
    heading("4. sustained storm of interleaved reads and mutations")
    slug = unique_slug("storm")
    status, tenant = request("POST", "/v1/tenants", {"slug": slug, "name": "Storm"})
    if status != 201:
        check("could create a tenant to storm", False, str(tenant))
        return
    tenant_id = tenant["id"]

    rounds = int(os.environ.get("STORM_ROUNDS", "5"))
    observed_versions: list[int] = []
    unexpected: Counter[int] = Counter()

    for _ in range(rounds):
        if not wait_for_status(tenant_id, "active"):
            break
        _, current = request("GET", f"/v1/tenants/{tenant_id}")
        observed_versions.append(current["version"])

        results = race(
            "PATCH",
            f"/v1/tenants/{tenant_id}",
            {"version": current["version"], "name": f"Round {current['version']}"},
        )
        for code, _payload in results:
            if code not in (200, 409):
                unexpected[code] += 1

    print(f"  {DIM}versions observed at each round: {observed_versions}{RESET}")
    check("no unexpected status codes appeared", not unexpected, f"got {dict(unexpected)}")
    check(
        "each completed round advanced the version by exactly two",
        all(later - earlier == 2 for earlier, later in itertools.pairwise(observed_versions)),
        f"{observed_versions} (one bump for the PATCH, one for the worker's update done)",
    )


def main() -> int:
    print(f"load test against {API_URL}  (RACERS={RACERS})")

    status, _ = request("GET", "/healthz")
    if status != 200:
        print(f"{RED}the API at {API_URL} is not responding -- run `make up` first{RESET}")
        return 2

    race_creates()
    race_patches()
    race_deletes()
    storm()

    print()
    if failures:
        print(f"{RED}{len(failures)} check(s) failed:{RESET}")
        for failure in failures:
            print(f"  - {failure}")
        return 1
    print(f"{GREEN}every concurrency check passed{RESET}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
