"""Keyset (cursor) pagination.

Offset pagination is wrong for a list that is being written to while it is read:
rows shift under the reader, so pages silently skip and repeat records. A cursor
over the same tuple the index is ordered by -- ``(created_at, id)`` -- gives
each page a stable starting point. ``id`` is the tiebreaker so identical
timestamps still produce a total order.

The cursor is base64-encoded JSON. That is opaque enough that clients do not
build them by hand, while staying trivially debuggable with ``base64 -d``.
"""

from __future__ import annotations

import base64
import binascii
import json
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import datetime
from uuid import UUID

from controlplane.domain.errors import BadRequest


@dataclass(frozen=True, slots=True)
class Cursor:
    """The position of the last row on the previous page."""

    created_at: datetime
    id: UUID


def encode_cursor(cursor: Cursor) -> str:
    raw = json.dumps(
        {"created_at": cursor.created_at.isoformat(), "id": str(cursor.id)},
        separators=(",", ":"),
    ).encode()
    return base64.urlsafe_b64encode(raw).decode().rstrip("=")


def decode_cursor(value: str) -> Cursor:
    """Decode a cursor, or raise :class:`BadRequest`.

    A client that passes a cursor from a different endpoint, a truncated one, or
    something it invented gets a 400 naming the parameter -- never a 500.
    """
    padding = "=" * (-len(value) % 4)
    try:
        payload = json.loads(base64.urlsafe_b64decode(value + padding))
        return Cursor(
            created_at=datetime.fromisoformat(payload["created_at"]), id=UUID(payload["id"])
        )
    except (
        binascii.Error,
        UnicodeDecodeError,
        json.JSONDecodeError,
        KeyError,
        TypeError,
        ValueError,
    ) as exc:
        raise BadRequest(
            "cursor is not a valid pagination cursor", details={"parameter": "cursor"}
        ) from exc


@dataclass(frozen=True, slots=True)
class Page[T]:
    """One page of results plus the cursor that fetches the next one."""

    items: Sequence[T]
    next_cursor: str | None


def build_page[T](
    rows: Sequence[T],
    *,
    limit: int,
    position: Callable[[T], Cursor],
) -> Page[T]:
    """Trim an over-fetched result set into a page.

    Callers ask the database for ``limit + 1`` rows. If the extra row came back
    there is at least one more page, so the extra is dropped and a cursor is
    emitted. If it did not, this is the last page and ``next_cursor`` is
    ``None`` -- which means a client never has to make one extra request to
    discover it has reached the end.
    """
    if len(rows) > limit:
        items = list(rows[:limit])
        return Page(items=items, next_cursor=encode_cursor(position(items[-1])))
    return Page(items=list(rows), next_cursor=None)
