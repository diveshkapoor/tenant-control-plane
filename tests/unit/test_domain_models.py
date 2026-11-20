"""Slug validation.

The slug ends up as a Kubernetes namespace, so an invalid one is not a cosmetic
problem. These cases are the ones that actually slip through a careless regex.
"""

from __future__ import annotations

import pytest

from controlplane.domain.models import (
    SLUG_MAX_LENGTH,
    SLUG_MIN_LENGTH,
    is_valid_slug,
    slug_error,
)

pytestmark = pytest.mark.unit


@pytest.mark.parametrize(
    "slug",
    [
        "abc",
        "a-b",
        "a1b",
        "acme-prod",
        "tenant-123",
        "a" + "b" * 26 + "c",  # exactly 28, the maximum
        "ab1",
        "a--b",  # consecutive dashes in the middle are permitted by the pattern
    ],
)
def test_valid_slugs(slug: str) -> None:
    assert is_valid_slug(slug), slug_error(slug)


@pytest.mark.parametrize(
    ("slug", "why"),
    [
        ("", "empty"),
        ("ab", "shorter than the minimum"),
        ("a" + "b" * 27 + "c", "longer than the maximum"),
        ("1abc", "must start with a letter"),
        ("-abc", "must start with a letter"),
        ("abc-", "must end alphanumeric"),
        ("Abc", "no uppercase"),
        ("aBc", "no uppercase"),
        ("abc_def", "underscores are not k8s-namespace safe"),
        ("abc def", "no spaces"),
        ("abc.def", "no dots"),
        ("ab\n", "a trailing newline must not sneak past the anchor"),
        ("abc\nabc", "no embedded newline"),
        ("ábc", "ascii only"),
    ],
)
def test_invalid_slugs(slug: str, why: str) -> None:
    assert not is_valid_slug(slug), f"{slug!r} should be rejected: {why}"
    assert slug_error(slug) is not None


def test_trailing_newline_is_rejected_not_merely_trimmed() -> None:
    """Python's ``$`` matches before a trailing newline; the pattern uses ``\\Z``.

    Without that, "abc\\n" passes validation here and is then rejected by
    Kubernetes much later, somewhere far less convenient.
    """
    assert not is_valid_slug("acme-prod\n")


def test_length_errors_say_so_rather_than_blaming_the_pattern() -> None:
    message = slug_error("ab")
    assert message is not None
    assert str(SLUG_MIN_LENGTH) in message
    assert str(SLUG_MAX_LENGTH) in message
