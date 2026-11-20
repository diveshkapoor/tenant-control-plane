"""Keyset cursors and page assembly."""

from __future__ import annotations

from datetime import UTC, datetime
from uuid import uuid4

import pytest

from controlplane.domain.errors import BadRequest, ErrorCode
from controlplane.repo.pagination import Cursor, build_page, decode_cursor, encode_cursor

pytestmark = pytest.mark.unit


def test_a_cursor_survives_a_round_trip() -> None:
    cursor = Cursor(created_at=datetime(2026, 11, 20, 7, 35, 12, 123000, tzinfo=UTC), id=uuid4())
    assert decode_cursor(encode_cursor(cursor)) == cursor


def test_cursors_are_url_safe_and_unpadded() -> None:
    """They travel in a query string, so no '+', '/' or '=' to re-encode."""
    encoded = encode_cursor(Cursor(created_at=datetime.now(UTC), id=uuid4()))
    assert not set(encoded) & set("+/=")


@pytest.mark.parametrize(
    "value",
    [
        "not-base64-at-all!!",
        "",
        "eyJmb28iOiJiYXIifQ",  # valid base64 JSON, wrong keys
        "bm90IGpzb24",  # valid base64, not JSON
        "eyJjcmVhdGVkX2F0Ijoibm90LWEtZGF0ZSIsImlkIjoieCJ9",  # right keys, junk values
    ],
)
def test_a_bad_cursor_is_a_400_not_a_500(value: str) -> None:
    """A client that invents a cursor must not be able to crash the endpoint."""
    with pytest.raises(BadRequest) as caught:
        decode_cursor(value)
    assert caught.value.code is ErrorCode.BAD_REQUEST
    assert caught.value.details == {"parameter": "cursor"}


def test_a_full_page_reports_the_next_cursor() -> None:
    """The query over-fetches by one; the extra row is the signal, not a count."""
    rows = [f"row-{index}" for index in range(4)]  # limit + 1
    page = build_page(
        rows, limit=3, position=lambda row: Cursor(created_at=datetime.now(UTC), id=uuid4())
    )
    assert list(page.items) == rows[:3]
    assert page.next_cursor is not None


def test_the_last_page_reports_no_cursor() -> None:
    """So a client never needs a trailing empty request to learn it is done."""
    rows = ["row-0", "row-1"]
    page = build_page(
        rows, limit=3, position=lambda row: Cursor(created_at=datetime.now(UTC), id=uuid4())
    )
    assert list(page.items) == rows
    assert page.next_cursor is None


def test_an_exactly_full_result_set_is_the_last_page() -> None:
    rows = ["row-0", "row-1", "row-2"]
    page = build_page(
        rows, limit=3, position=lambda row: Cursor(created_at=datetime.now(UTC), id=uuid4())
    )
    assert page.next_cursor is None
