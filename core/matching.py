"""Event-type matching with trailing wildcards.

Event types are dot-delimited (e.g. ``orders.created.eu``). Subscription
patterns may only use *trailing* wildcards:

- ``*`` matches exactly one segment.
- ``#`` matches zero or more trailing segments.

We match by precomputing the (small) candidate-pattern set for an event and
testing array overlap against the GIN-indexed ``endpoints.subscribed_types``.
"""
import re

_SEGMENT = re.compile(r"[a-z0-9_]+")


def validate_pattern(pattern: str) -> None:
    """Reject anything but trailing wildcards and lowercase segments."""
    segments = pattern.split(".")
    if not pattern or segments == [""]:
        raise ValueError("empty pattern")
    for i, seg in enumerate(segments):
        is_last = i == len(segments) - 1
        if seg in ("*", "#"):
            if not is_last:
                raise ValueError(f"'{seg}' may only appear as the final segment")
        elif not _SEGMENT.fullmatch(seg):
            raise ValueError(f"invalid segment: {seg!r}")


def validate_event_type(event_type: str) -> None:
    """An event type is a concrete, wildcard-free, dot-delimited name."""
    segments = event_type.split(".")
    if not event_type or segments == [""]:
        raise ValueError("empty event_type")
    for seg in segments:
        if not _SEGMENT.fullmatch(seg):
            raise ValueError(f"invalid event_type segment: {seg!r}")


def candidate_patterns(event_type: str) -> list[str]:
    """All patterns that could match this event. Size = n + 3 for an n-segment type."""
    segments = event_type.split(".")
    out = [event_type, "#"]                               # exact, global catch-all
    if len(segments) >= 2:
        out.append(".".join(segments[:-1]) + ".*")        # parent + single-segment wildcard
    for i in range(1, len(segments) + 1):
        out.append(".".join(segments[:i]) + ".#")         # catch-all at each prefix depth
    return out
# 'orders.created.eu' -> ['orders.created.eu','#','orders.created.*',
#                          'orders.#','orders.created.#','orders.created.eu.#']
