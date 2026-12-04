from datetime import datetime, timedelta

import pytest

from demand_forecast import features as ft
from demand_forecast.registry import Champion
from demand_forecast.retrain import (
    DataError,
    NotDue,
    RetrainConfig,
    check_data,
    holdout_start,
    promotion,
    retrain_due,
)

WEEK = timedelta(days=7)
CHAMPION = Champion(version="3", data_end=datetime(2026, 2, 1))


def test_first_model_is_always_due():
    assert retrain_due(datetime(2026, 2, 1), None, WEEK) == "no champion yet"


def test_not_due_until_a_week_of_new_data():
    with pytest.raises(NotDue):
        retrain_due(datetime(2026, 2, 7, 23), CHAMPION, WEEK)
    assert "new data" in retrain_due(datetime(2026, 2, 8), CHAMPION, WEEK)


def test_empty_mart_is_not_due():
    with pytest.raises(NotDue):
        retrain_due(None, CHAMPION, WEEK)


def test_holdout_never_overlaps_the_champion_training_data():
    fourteen = timedelta(days=14)
    # 10 days of new data: the holdout is those 10 days, not the usual 14
    assert holdout_start(datetime(2026, 2, 11), CHAMPION, fourteen) == (CHAMPION.data_end, True)
    # Plenty of new data: the most recent 14 days
    assert holdout_start(datetime(2026, 3, 1), CHAMPION, fourteen) == (datetime(2026, 2, 15), True)
    assert holdout_start(datetime(2026, 3, 1), None, fourteen) == (datetime(2026, 2, 15), True)


def test_forced_run_without_new_data_scores_on_seen_hours():
    start, unseen = holdout_start(CHAMPION.data_end, CHAMPION, timedelta(days=14))
    assert start == datetime(2026, 1, 18)
    assert unseen is False


@pytest.mark.parametrize(
    ("challenger", "champion", "baseline", "promoted"),
    [
        (0.18, None, 0.25, True),  # first model, clearly beats the baseline
        (0.24, None, 0.25, False),  # first model, barely better than the baseline
        (0.18, 0.19, 0.25, True),  # better than the champion
        (0.18, 0.18, 0.25, True),  # as good as the champion: keep the fresher model
        (0.19, 0.18, 0.25, False),  # worse than the champion
    ],
)
def test_promotion(challenger, champion, baseline, promoted):
    assert promotion(challenger, champion, baseline, RetrainConfig())[0] is promoted


def test_short_history_waits_instead_of_failing():
    # Right after a lakehouse reset: skipped runs, not failures
    with pytest.raises(NotDue, match="history"):
        check_data(timedelta(days=20), 0.0, RetrainConfig())


def test_check_data_tolerates_a_short_gap_but_not_a_broken_window():
    check_data(timedelta(days=90), 0.065, RetrainConfig())
    with pytest.raises(DataError, match="missing"):
        check_data(timedelta(days=90), 0.15, RetrainConfig())


def test_wape():
    assert ft.wape([10, 0, 10], [8, 1, 12]) == pytest.approx(5 / 20)
