import pytest

from core.matching import validate_pattern, validate_event_type, candidate_patterns


# --- validate_pattern -------------------------------------------------------

@pytest.mark.parametrize("pattern", [
    "orders.created.eu",
    "orders.*",
    "orders.created.#",
    "user.created.*",
    "#",
    "orders.#",
])
def test_valid_patterns(pattern):
    validate_pattern(pattern)  # should not raise


@pytest.mark.parametrize("pattern", [
    "orders.*.eu",      # wildcard not trailing
    "orders.#.eu",      # wildcard not trailing
    "Orders.created",   # uppercase
    "orders..created",  # empty segment
    "",                 # empty
    "orders.cr$ated",   # bad char
])
def test_invalid_patterns(pattern):
    with pytest.raises(ValueError):
        validate_pattern(pattern)


# --- validate_event_type ----------------------------------------------------

def test_event_type_rejects_wildcards():
    for bad in ["orders.*", "orders.#", "", "Orders.created"]:
        with pytest.raises(ValueError):
            validate_event_type(bad)
    validate_event_type("orders.created.eu")  # ok


# --- candidate_patterns -----------------------------------------------------

def test_candidate_patterns_three_segments():
    cands = set(candidate_patterns("orders.created.eu"))
    assert cands == {
        "orders.created.eu",
        "#",
        "orders.created.*",
        "orders.#",
        "orders.created.#",
        "orders.created.eu.#",
    }


def test_candidate_patterns_single_segment():
    cands = set(candidate_patterns("orders"))
    # no parent ".*" for single-segment types
    assert "orders" in cands
    assert "#" in cands
    assert "orders.#" in cands
    assert not any(c.endswith(".*") for c in cands)


def test_star_matches_exactly_one_segment():
    # orders.* must be a candidate for orders.created but NOT for orders.created.eu
    assert "orders.*" in candidate_patterns("orders.created")
    assert "orders.*" not in candidate_patterns("orders.created.eu")


def test_hash_matches_zero_or_more():
    # orders.# is a candidate at every depth under orders
    assert "orders.#" in candidate_patterns("orders.created")
    assert "orders.#" in candidate_patterns("orders.created.eu")
    # global catch-all is always present
    assert "#" in candidate_patterns("anything.at.all")
