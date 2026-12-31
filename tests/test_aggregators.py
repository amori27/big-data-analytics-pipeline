import pytest

from src.aggregators import DataAggregator, create_summary_report


def rows(df, *cols):
    return [tuple(r[c] for c in cols) for r in df.orderBy("region", "day").collect()]


def test_aggregate(sales):
    out = DataAggregator.aggregate(sales, ["region"], {"amount": "sum", "day": "max"})
    result = {r.region: (r.amount, r.day) for r in out.collect()}
    assert result == {"east": (60.0, 3), "west": (5.0, 2)}


def test_aggregate_rejects_unknown_function(sales):
    with pytest.raises(ValueError):
        DataAggregator.aggregate(sales, ["region"], {"amount": "median"})


def test_running_total(sales):
    out = DataAggregator.running_total(sales.dropna(), ["region"], "day", "amount")
    assert rows(out, "running_total") == [(10.0,), (30.0,), (60.0,), (5.0,)]


def test_moving_average(sales):
    out = DataAggregator.moving_average(sales.dropna(), ["region"], "day", "amount", 1)
    assert rows(out, "moving_avg") == [(10.0,), (15.0,), (25.0,), (5.0,)]


def test_rank_and_dense_rank(spark):
    df = spark.createDataFrame([(1,), (1,), (2,)], "score int")
    ranked = DataAggregator.rank(df, None, "score")
    ranked = DataAggregator.dense_rank(ranked, None, "score")
    assert sorted((r["rank"], r.dense_rank) for r in ranked.collect()) == [
        (1, 1),
        (1, 1),
        (3, 2),
    ]


def test_lag_and_lead(sales):
    out = DataAggregator.lag_column(sales, ["region"], "day", "amount")
    out = DataAggregator.lead_column(out, ["region"], "day", "amount")
    assert rows(out, "amount_lag", "amount_lead")[:3] == [
        (None, 20.0),
        (10.0, 30.0),
        (20.0, None),
    ]


def test_summary_report(sales):
    report = {
        r.region: r for r in create_summary_report(sales, "region", "amount").collect()
    }
    assert report["east"]["count"] == 3
    assert report["east"]["average"] == 20.0
    assert report["west"]["count"] == 1
