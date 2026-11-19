# Big Data Analytics Pipeline

PySpark ETL pipeline with Delta Lake — reads from S3/GCS, applies DataFrame transformations and aggregations, writes to data warehouses and data lakes.

> **A note on setup:** despite what the name suggests, this project doesn't need a GPU or CUDA at all — the slow part is Spark/Delta and its Java runtime. To just check that the repository is healthy, run `uv run --with pytest pytest tests/ -q`; the tests are smoke tests and don't need Spark. To actually run the pipeline, install Java 17+ first, then `pip install -r requirements.txt`, and give Spark a local master (`local[*]`) when you're testing on your laptop. Cloud credentials are only needed if you read from or write to S3/GCS.

## Usage

```python
from src.pipeline import DataPipeline
pipeline = DataPipeline(spark_master="local[*]")
pipeline.load_data("s3://bucket/data.csv")
pipeline.transform(...)
pipeline.save("s3://bucket/output/")
```

## License

MIT
