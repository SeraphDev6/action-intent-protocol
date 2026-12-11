import pytest

from aip_broker import Outcome, Stakes, Thresholds, decide

SAFE = Stakes("safe", 0)
REVERSIBLE = Stakes("reversible", 1)
IRREVERSIBLE = Stakes("irreversible", 0)
RISKY = Stakes("reversible", 2)


@pytest.mark.parametrize(
    "top, runner, none, stakes, expected",
    [
        (0.60, 0.0, None, SAFE, Outcome.ACT),
        (0.59, 0.0, None, SAFE, Outcome.WAIT),
        (0.85, 0.10, None, REVERSIBLE, Outcome.ACT),
        (0.85, 0.60, None, REVERSIBLE, Outcome.ASK),  # confident but not clearly ahead
        (0.70, 0.10, None, REVERSIBLE, Outcome.ASK),
        (0.40, 0.10, None, REVERSIBLE, Outcome.WAIT),
        (1.00, 0.0, None, IRREVERSIBLE, Outcome.ASK),  # never acts without asking
        (0.45, 0.0, None, IRREVERSIBLE, Outcome.WAIT),
        (1.00, 0.0, None, RISKY, Outcome.ASK),  # risk tier 2 always confirms
        (1.00, 0.0, None, Stakes("safe", 3), Outcome.ASK),  # risk outranks a 'safe' label
    ],
)
def test_gate_table(top, runner, none, stakes, expected):
    assert decide(top, runner, none, stakes) is expected


def test_none_at_least_as_likely_means_wait():
    assert decide(0.45, 0.0, 0.50, SAFE) is Outcome.WAIT
    assert decide(0.45, 0.0, 0.45, IRREVERSIBLE) is Outcome.WAIT


def test_thresholds_are_tunable():
    strict = Thresholds(safe_act=0.95)
    assert decide(0.9, 0.0, None, SAFE, strict) is Outcome.WAIT
