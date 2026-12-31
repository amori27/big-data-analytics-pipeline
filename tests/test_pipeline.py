import pytest

from src.pipeline import DataPipeline, create_pipeline


@pytest.fixture
def pipeline(spark):
    p = DataPipeline(spark_master="local[1]")
    p.spark = spark
    return p


def test_csv_roundtrip_transform_and_sql(pipeline, tmp_path):
    src = tmp_path / "in.csv"
    src.write_text("name,qty\na,1\nb,5\nc,3\n")

    df = pipeline.load_csv(str(src))
    assert df.count() == 3

    pipeline.transform(lambda d, n: d.filter(d.qty > n), 2)
    result = pipeline.execute_sql("SELECT SUM(qty) AS total FROM items", "items")
    assert result.collect()[0].total == 8

    out = tmp_path / "out"
    pipeline.save_parquet(str(out))
    assert pipeline.load_parquet(str(out)).count() == 2


def test_json_save_and_load(pipeline, tmp_path, sales):
    pipeline.dataframe = sales
    pipeline.save_json(str(tmp_path / "json"))
    assert pipeline.load_json(str(tmp_path / "json")).count() == 5


def test_operations_require_data():
    p = DataPipeline()
    with pytest.raises(ValueError):
        p.transform(lambda d: d)
    with pytest.raises(ValueError):
        p.save_csv("unused")
    with pytest.raises(ValueError):
        p.execute_sql("SELECT 1")


def test_create_pipeline_uses_config():
    p = create_pipeline("job", {"spark_master": "local[2]"})
    assert p.app_name == "job"
    assert p.spark_master == "local[2]"
