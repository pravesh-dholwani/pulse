import pytest

from core.backoff import RetryPolicy, Strategy, resolve_policy


def test_fixed_strategy_is_constant():
    p = RetryPolicy(strategy=Strategy.FIXED, base_s=10, jitter_s=0, cap_s=10_000)
    assert p.delay(0).total_seconds() == 10
    assert p.delay(5).total_seconds() == 10


def test_linear_strategy_grows_linearly():
    p = RetryPolicy(strategy=Strategy.LINEAR, base_s=10, jitter_s=0, cap_s=10_000)
    assert p.delay(0).total_seconds() == 10   # (0+1)*10
    assert p.delay(1).total_seconds() == 20
    assert p.delay(2).total_seconds() == 30


def test_exponential_strategy_grows_geometrically():
    p = RetryPolicy(strategy=Strategy.EXPONENTIAL, base_s=10, factor=2, jitter_s=0, cap_s=10_000)
    assert p.delay(0).total_seconds() == 10   # 10 * 2^0
    assert p.delay(1).total_seconds() == 20
    assert p.delay(2).total_seconds() == 40
    assert p.delay(3).total_seconds() == 80


def test_cap_is_respected():
    p = RetryPolicy(strategy=Strategy.EXPONENTIAL, base_s=10, factor=2, jitter_s=0, cap_s=50)
    assert p.delay(10).total_seconds() == 50


def test_jitter_within_bounds():
    p = RetryPolicy(strategy=Strategy.FIXED, base_s=10, jitter_s=5, cap_s=10_000)
    for _ in range(100):
        d = p.delay(0).total_seconds()
        assert 10 <= d <= 15


def test_is_exhausted():
    p = RetryPolicy(max_attempts=3)
    assert not p.is_exhausted(2)
    assert p.is_exhausted(3)
    assert p.is_exhausted(4)


# --- validation -------------------------------------------------------------

@pytest.mark.parametrize("kwargs", [
    {"base_s": 0},
    {"base_s": -1},
    {"factor": 0.5},
    {"cap_s": 5, "base_s": 10},   # cap < base
    {"jitter_s": -1},
    {"max_attempts": 0},
])
def test_invalid_policies_raise(kwargs):
    with pytest.raises(ValueError):
        RetryPolicy(**kwargs)


# --- resolve_policy ---------------------------------------------------------

def test_resolve_none_returns_default():
    default = RetryPolicy()
    assert resolve_policy(None, default) is default
    assert resolve_policy({}, default) is default


def test_resolve_merges_subset():
    default = RetryPolicy(max_attempts=12, base_s=10)
    merged = resolve_policy({"max_attempts": 3}, default)
    assert merged.max_attempts == 3
    assert merged.base_s == 10  # unchanged


def test_resolve_coerces_types_and_strategy():
    default = RetryPolicy()
    merged = resolve_policy(
        {"strategy": "linear", "base_s": "5", "max_attempts": "7"}, default)
    assert merged.strategy is Strategy.LINEAR
    assert merged.base_s == 5.0
    assert merged.max_attempts == 7


def test_resolve_revalidates_merged_result():
    default = RetryPolicy(base_s=10, cap_s=21_600)
    with pytest.raises(ValueError):
        resolve_policy({"max_attempts": 0}, default)
    with pytest.raises(ValueError):
        resolve_policy({"cap_s": 5}, default)   # cap < base after merge


def test_resolve_bad_strategy_raises():
    with pytest.raises(ValueError):
        resolve_policy({"strategy": "nonsense"}, RetryPolicy())
