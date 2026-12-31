import pytest

from src.transformers import DataTransformer, apply_transformation_pipeline


def test_clean_nulls(sales):
    assert DataTransformer.clean_nulls(sales).count() == 4
    filled = DataTransformer.clean_nulls(sales, "fill", {"amount": 0.0})
    assert filled.filter("amount IS NULL").count() == 0


def test_remove_duplicates(spark):
    df = spark.createDataFrame([(1, "a"), (1, "a"), (1, "b")], "id int, v string")
    assert DataTransformer.remove_duplicates(df).count() == 2
    assert DataTransformer.remove_duplicates(df, ["id"]).count() == 1


def test_derived_rename_and_filter(sales):
    df = DataTransformer.add_derived_column(sales, "double_amount", "amount * 2")
    df = DataTransformer.rename_columns(df, {"region": "area"})
    df = DataTransformer.filter_rows(df, "double_amount > 30")
    assert sorted(r.double_amount for r in df.collect()) == [40.0, 60.0]
    assert "area" in df.columns


def test_normalize_column(sales):
    df = DataTransformer.normalize_column(sales.dropna(), "amount")
    values = [r.amount_normalized for r in df.collect()]
    assert sum(values) == pytest.approx(0.0, abs=1e-9)


def test_normalize_constant_column(spark):
    df = spark.createDataFrame([(1.0,), (1.0,)], "x double")
    out = DataTransformer.normalize_column(df, "x", "z")
    assert [r.z for r in out.collect()] == [0.0, 0.0]


def test_bucket_column(spark):
    df = spark.createDataFrame([(0.05,), (0.55,), (0.95,)], "score double")
    out = DataTransformer.bucket_column(df, "score", 4)
    assert [r.bucket for r in out.collect()] == [0, 2, 3]


def test_parse_json_column(spark):
    df = spark.createDataFrame([('{"a": 1, "b": "x"}',)], "payload string")
    out = DataTransformer.parse_json_column(df, "payload", "a int, b string")
    row = out.collect()[0]
    assert row.payload.a == 1
    assert row.payload.b == "x"


def test_transformation_pipeline(sales):
    out = apply_transformation_pipeline(
        sales,
        [
            {"type": "clean_nulls"},
            {"type": "filter", "params": {"condition": "region = 'east'"}},
            {
                "type": "add_derived",
                "params": {"column_name": "x", "expression": "day + 1"},
            },
        ],
    )
    assert [r.x for r in out.orderBy("day").collect()] == [2, 3, 4]


def test_transformation_pipeline_rejects_unknown_type(sales):
    with pytest.raises(ValueError):
        apply_transformation_pipeline(sales, [{"type": "explode"}])
