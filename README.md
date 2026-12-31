# Big Data Analytics Pipeline

PySpark ETL helpers: load CSV/JSON/Parquet into a DataFrame, apply cleaning
transformations and window aggregations, and write the result back out.

## Requirements

- Python 3.10+
- Java 17+ (required by Spark)

```bash
pip install -r requirements.txt
pytest tests/ -q
```

Reading from S3 or GCS works through the usual Spark/Hadoop connectors
(`s3a://`, `gs://`) once they are configured for your Spark installation.

## Usage

```python
from src.aggregators import DataAggregator
from src.pipeline import DataPipeline
from src.transformers import DataTransformer

pipeline = DataPipeline(spark_master="local[*]")
pipeline.load_csv("data/sales.csv")
pipeline.transform(DataTransformer.clean_nulls, strategy="drop")
pipeline.transform(DataAggregator.aggregate, ["region"], {"amount": "sum"})
pipeline.save_parquet("output/sales_by_region")
pipeline.stop()
```

## License

MIT
