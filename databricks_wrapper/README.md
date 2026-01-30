# MageData SDK - Enhanced for Databricks

A Python SDK for data anonymization with first-class support for Apache Spark and Databricks. Built for production workloads with enterprise-grade features: connection pooling, intelligent retry logic, distributed processing, and comprehensive observability.

## Installation

Install from wheel file:
```bash
pip install magedata_sdk-0.1.0-py3-none-any.whl
```

For Databricks clusters, upload the wheel to DBFS and install:
```python
%pip install /dbfs/path/to/magedata_sdk-0.1.0-py3-none-any.whl
```

## Quick Start

### Pandas (Small to Medium Datasets)

```python
from databricks_wrapper import MageDataClient
import pandas as pd

# Initialize client (API key from environment variable)
client = MageDataClient(
    base_url="https://api.magedata.com",
    api_key="your-api-key",
    max_workers=5,          # Parallel API calls
    request_timeout=60,     # Seconds
    batch_size=1000         # Rows per API call
)

# Load and anonymize data
df = pd.read_csv("data.csv")
masked_df = client.anonymize_dataframe(
    df,
    column_mappings={
        "ssn": "SSN",
        "email": "Email Address",
        "phone": "Phone Number"
    },
    show_progress=True
)

# Check performance statistics
print(client.get_stats())

# Cleanup
client.close()
```

### Spark/Databricks (Large Datasets)

```python
from databricks_wrapper import MageDataClient

# Initialize with context manager (auto cleanup)
with MageDataClient(
    base_url="https://api.magedata.com",
    api_key=dbutils.secrets.get("scope", "magedata_key"),
    max_workers=10,
    batch_size=1000
) as client:

    # Read from Delta Lake
    df = spark.table("catalog.schema.raw_customers")

    # Distributed anonymization (uses mapInPandas)
    masked_df = client.anonymize_spark_dataframe(
        df,
        column_mappings={
            "ssn": "SSN",
            "email": "Email Address",
            "first_name": "First Name",
            "last_name": "Last Name"
        }
    )

    # Write back to Delta Lake
    masked_df.write.format("delta").mode("overwrite").saveAsTable(
        "catalog.schema.masked_customers"
    )

    # Note: client.get_stats() returns zeros in Spark mode
    # due to distributed execution. Use manual tracking instead:
    result_count = spark.table("catalog.schema.masked_customers").count()
    print(f"Processed {result_count:,} rows")
```

## Environment Variables

The SDK supports environment variables for configuration:

```bash
export MAGEDATA_BASE_URL="https://api.magedata.com"
export MAGEDATA_API_KEY="your-api-key"
```

Then initialize without arguments:
```python
client = MageDataClient()  # Reads from environment
```

## Features

### 🚀 Performance
- ✅ **Connection pooling** - Persistent HTTP sessions for reduced overhead
- ✅ **Parallel API calls** - ThreadPoolExecutor for concurrent requests
- ✅ **Automatic batching** - Configurable batch sizes (up to 1000 rows)
- ✅ **Distributed Spark processing** - Uses `mapInPandas` for scalability
- ✅ **Lazy evaluation** - Spark transformations for efficient pipelines

### 🛡️ Reliability
- ✅ **Intelligent retry logic** - Exponential backoff with jitter
- ✅ **Rate limit handling** - Respects `Retry-After` headers
- ✅ **Null value handling** - Preserves null/None values correctly
- ✅ **Error isolation** - Failed batches don't crash entire job
- ✅ **Timeout configuration** - Per-request timeout controls

### 📊 Observability
- ✅ **Comprehensive logging** - Structured logging with Python's logging module
- ✅ **Performance metrics** - Rows/second, API latency, retry counts
- ✅ **Progress tracking** - Optional tqdm progress bars (pandas mode)
- ✅ **Statistics API** - `get_stats()` for monitoring

### 🔧 Enterprise Ready
- ✅ **Type hints** - Full type annotations for IDE support
- ✅ **Context manager** - Automatic resource cleanup
- ✅ **Input validation** - Early validation with clear error messages
- ✅ **Environment configuration** - Support for env vars and secrets
- ✅ **Delta Lake integration** - Native Databricks/Delta compatibility

## Advanced Usage

### Custom Spark UDF (Fine-Grained Control)

For cases where you need column-by-column control:

```python
from databricks_wrapper import create_masking_udf

# Create UDF for specific data classification
mask_ssn = create_masking_udf(
    base_url="https://api.magedata.com",
    api_key="your-key",
    dc_name="SSN",
    max_workers=5
)

# Apply to single column
df = df.withColumn("ssn", mask_ssn(df.ssn))
```

**Note**: For multiple columns, prefer `anonymize_spark_dataframe()` for better performance.

### Batch Processing Large Tables

Process very large tables in partitions:

```python
partitions = spark.sql("""
    SELECT DISTINCT year, month FROM customers
""").collect()

for partition in partitions:
    year, month = partition.year, partition.month

    # Process one partition
    partition_df = spark.table("customers").filter(
        (col("year") == year) & (col("month") == month)
    )

    masked_df = client.anonymize_spark_dataframe(
        partition_df,
        column_mappings={"ssn": "SSN"}
    )

    # Append to output table
    masked_df.write.format("delta").mode("append").saveAsTable("customers_masked")
```

### Logging Configuration

Configure logging for your application:

```python
import logging

# Set log level
logging.basicConfig(level=logging.INFO)

# Get SDK logger
logger = logging.getLogger('databricks_wrapper')
logger.setLevel(logging.DEBUG)
```

### Performance Tuning

```python
# For high-throughput scenarios
client = MageDataClient(
    base_url="https://api.magedata.com",
    api_key="your-key",
    max_workers=20,        # More parallel calls
    request_timeout=120,   # Longer timeout for large batches
    batch_size=1000        # Maximum batch size
)

# For rate-limited scenarios
client = MageDataClient(
    base_url="https://api.magedata.com",
    api_key="your-key",
    max_workers=2,         # Fewer parallel calls
    request_timeout=60,
    batch_size=500         # Smaller batches
)
```

## API Reference

### MageDataClient

**Constructor Parameters**:
- `base_url` (str, optional): API endpoint. Defaults to `MAGEDATA_BASE_URL` env var.
- `api_key` (str, optional): API authentication key. Defaults to `MAGEDATA_API_KEY` env var.
- `max_workers` (int): Number of parallel API calls. Default: 5.
- `request_timeout` (int): Timeout in seconds for API requests. Default: 60.
- `batch_size` (int): Rows per API call (1-1000). Default: 1000.

**Methods**:
- `anonymize_dataframe(df, column_mappings, show_progress=True, null_placeholder="__NULL__")` → pd.DataFrame
- `anonymize_spark_dataframe(spark_df, column_mappings, null_placeholder="__NULL__")` → Spark DataFrame
- `get_stats()` → dict - Returns performance metrics
- `reset_stats()` → None - Resets performance counters
- `close()` → None - Closes HTTP session

**Performance Stats**:
```python
{
    "total_rows": 10000,
    "total_api_calls": 10,
    "total_time_seconds": 15.23,
    "rows_per_second": 656.54,
    "avg_api_call_ms": 1523.0,
    "failed_batches": 0,
    "retry_count": 2
}
```

## Best Practices

1. **Use context managers** for automatic cleanup:
   ```python
   with MageDataClient(...) as client:
       # Your code here
   ```

2. **Store credentials securely**:
   - Databricks: Use `dbutils.secrets`
   - Other environments: Use environment variables

3. **Monitor performance**:
   ```python
   stats = client.get_stats()
   logger.info(f"Processed {stats['rows_per_second']} rows/sec")
   ```

4. **Handle failures gracefully**:
   - Failed batches return `None` values
   - Check `failed_batches` in stats
   - Implement retry at application level if needed

5. **Optimize Spark jobs**:
   - Use predicate pushdown (WHERE clauses)
   - Partition large tables
   - Optimize Delta tables with ZORDER
   - Cache intermediate results if needed

## Troubleshooting

**Import Error**:
```python
# ❌ Wrong
from magedata_client import MageDataClient

# ✅ Correct
from databricks_wrapper import MageDataClient
```

**API Key Issues**:
- Verify environment variable is set: `echo $MAGEDATA_API_KEY`
- Check Databricks secret scope: `dbutils.secrets.list("scope")`

**Performance Issues**:
- Increase `max_workers` for more parallelism
- Increase `batch_size` (up to 1000) for fewer API calls
- Check `get_stats()` for bottlenecks

**Spark Serialization Errors**:
- Use `anonymize_spark_dataframe()` instead of custom UDFs
- The SDK handles serialization internally using `mapInPandas`

**Stats Return Zeros in Spark Mode**:
- `client.get_stats()` returns all zeros after `anonymize_spark_dataframe()`
- **This is expected** - stats are local to each executor and don't aggregate to driver
- **Solution**: Track manually at application level:
  ```python
  import time
  start = time.time()
  input_count = spark_df.count()

  # ... anonymize ...

  output_count = result_df.count()
  elapsed = time.time() - start
  print(f"Processed {input_count:,} rows in {elapsed:.1f}s ({input_count/elapsed:.1f} rows/sec)")
  ```
- See `SPARK_STATS_LIMITATION.md` for detailed explanation and workarounds

## Development

Build wheel file:
```bash
python -m build
```

Run tests:
```bash
pytest tests/ -v --cov=databricks_wrapper
```

## License

MIT License - See LICENSE file for details

## Support

For issues, questions, or feature requests, contact: MageData Support
