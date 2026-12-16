"""Unit tests for the pure Gold logic in src/pipeline/logic.py.

These run locally with plain pytest, no Databricks and no Spark:
    python -m pytest tests/

PySpark is not installed in every local environment, so the tests
exercise logic.py, which is a deliberate pure-Python mirror of the
Spark implementations in gold_pyspark.py and gold_sql.py. The rules
under test are the decisions documented in PROCESS.md:
Q05 exclusion, partial-year flagging, tie handling, stddev flavours,
and the Q3 left join.
"""

import math

import pytest

from pipeline.logic import (
    best_year_per_series,
    filter_quarters,
    is_quarter_period,
    join_population,
    population_stats,
)

POPULATIONS_2013_2018 = [316128839, 318857056, 321418821, 323127515, 325719178, 327167439]


def row(series_id, year, period, value):
    return {"series_id": series_id, "year": year, "period": period, "value": value}


# --- Period handling -------------------------------------------------------

def test_q05_is_not_a_quarter():
    assert is_quarter_period("Q01")
    assert is_quarter_period("Q04")
    assert not is_quarter_period("Q05")


def test_filter_quarters_drops_annual_average():
    rows = [row("S1", 2020, "Q01", 1.0), row("S1", 2020, "Q05", 99.0)]
    kept = filter_quarters(rows)
    assert len(kept) == 1
    assert kept[0]["period"] == "Q01"


# --- Q1 --------------------------------------------------------------------

def test_q1_expected_answers():
    stats = population_stats(POPULATIONS_2013_2018)
    assert stats["mean"] == pytest.approx(322069808.0)
    assert stats["stddev_sample"] == pytest.approx(4158441.040908095)
    assert stats["stddev_pop"] == pytest.approx(3796119.936934378)


def test_sample_stddev_is_larger_than_population_stddev():
    stats = population_stats(POPULATIONS_2013_2018)
    assert stats["stddev_sample"] > stats["stddev_pop"]


def test_population_stats_rejects_empty():
    with pytest.raises(ValueError):
        population_stats([])


# --- Q2 --------------------------------------------------------------------

def test_best_year_uses_quarter_sum():
    # The worked example from the brief itself.
    rows = [
        row("PRS30006011", 1995, "Q01", 1),
        row("PRS30006011", 1995, "Q02", 2),
        row("PRS30006011", 1996, "Q01", 3),
        row("PRS30006011", 1996, "Q02", 4),
    ]
    result = best_year_per_series(rows)
    assert result[0]["best_year"] == 1996
    assert result[0]["summed_value"] == pytest.approx(7.0)


def test_best_year_ignores_q05_annual_average():
    rows = [
        row("S1", 2020, "Q01", 1.0),
        row("S1", 2020, "Q05", 1000.0),  # would win if it were counted
        row("S1", 2021, "Q01", 2.0),
    ]
    result = best_year_per_series(rows)
    assert result[0]["best_year"] == 2021
    assert result[0]["summed_value"] == pytest.approx(2.0)


def test_partial_year_can_win_but_is_flagged():
    # Mirrors the real PRS32006212 case: 1987 wins on 3 quarters.
    rows = [
        row("S1", 1987, "Q01", 10.0),
        row("S1", 1987, "Q02", 5.0),
        row("S1", 1987, "Q03", 3.7),
        row("S1", 1988, "Q01", 1.0),
        row("S1", 1988, "Q02", 1.0),
        row("S1", 1988, "Q03", 1.0),
        row("S1", 1988, "Q04", 1.0),
    ]
    result = best_year_per_series(rows)
    assert result[0]["best_year"] == 1987
    assert result[0]["summed_value"] == pytest.approx(18.7)
    assert result[0]["quarters_in_year"] == 3
    assert result[0]["is_complete_year"] is False


def test_complete_year_flag_true_for_four_quarters():
    rows = [row("S1", 2020, period, 1.0) for period in ("Q01", "Q02", "Q03", "Q04")]
    result = best_year_per_series(rows)
    assert result[0]["is_complete_year"] is True


def test_tie_goes_to_earliest_year():
    rows = [row("S1", 2001, "Q01", 5.0), row("S1", 2000, "Q01", 5.0)]
    result = best_year_per_series(rows)
    assert result[0]["best_year"] == 2000


def test_one_result_row_per_series():
    rows = [row("A", 2020, "Q01", 1.0), row("B", 2020, "Q01", 2.0)]
    result = best_year_per_series(rows)
    assert [r["series_id"] for r in result] == ["A", "B"]


# --- Q3 --------------------------------------------------------------------

def test_left_join_keeps_years_without_population():
    bls = [row("PRS30006032", 2020, "Q01", -7.0), row("PRS30006032", 2013, "Q01", 0.5)]
    joined = join_population(bls, {2013: 316128839})
    assert len(joined) == 2
    by_year = {r["year"]: r for r in joined}
    assert by_year[2013]["population"] == 316128839
    assert by_year[2020]["population"] is None


def test_stddev_matches_manual_calculation():
    values = [2.0, 4.0, 4.0, 4.0, 5.0, 5.0, 7.0, 9.0]
    stats = population_stats(values)
    assert stats["mean"] == pytest.approx(5.0)
    assert stats["stddev_pop"] == pytest.approx(2.0)
    assert stats["stddev_sample"] == pytest.approx(math.sqrt(32.0 / 7.0))
