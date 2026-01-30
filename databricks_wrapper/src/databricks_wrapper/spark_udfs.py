"""
Spark UDF helpers for MageData SDK

Note: For production use, prefer using the anonymize_spark_dataframe method
of MageDataClient, which uses mapInPandas for better performance and
avoids serialization issues.

These UDF helpers are provided for advanced use cases where you need
fine-grained control over individual column transformations.
"""

from typing import Callable
import pandas as pd
from .magedata_client import MageDataClient


def create_masking_udf(
    base_url: str,
    api_key: str,
    dc_name: str,
    max_workers: int = 5,
    request_timeout: int = 60,
    batch_size: int = 1000
) -> Callable:
    """
    Factory function to create Spark pandas UDFs for specific data classifications

    This creates a UDF by passing configuration instead of a client instance,
    which avoids serialization issues in Spark.

    Args:
        base_url: API endpoint URL
        api_key: Your API key
        dc_name: Data classification name (e.g., "SSN", "Email Address")
        max_workers: Number of parallel API calls
        request_timeout: Timeout for API requests in seconds
        batch_size: Number of rows per API call

    Returns:
        Pandas UDF function for use in Spark

    Example:
        >>> mask_ssn = create_masking_udf(
        ...     base_url="https://api.magedata.com",
        ...     api_key="your-key",
        ...     dc_name="SSN"
        ... )
        >>> df = df.withColumn("ssn", mask_ssn(df.ssn))

    Warning:
        For processing multiple columns, prefer using
        client.anonymize_spark_dataframe() which is more efficient.
    """
    try:
        from pyspark.sql.functions import pandas_udf
        from pyspark.sql.types import StringType
    except ImportError:
        raise ImportError("PySpark is required to use Spark UDFs")

    @pandas_udf(StringType())
    def mask_udf(column: pd.Series) -> pd.Series:
        """
        UDF that creates a client instance on each executor
        and masks the column values
        """
        # Create client instance on the executor
        client = MageDataClient(
            base_url=base_url,
            api_key=api_key,
            max_workers=max_workers,
            request_timeout=request_timeout,
            batch_size=batch_size
        )

        try:
            # Handle nulls
            null_mask = column.isna()
            values = column.fillna("__NULL__").astype(str).tolist()

            # Mask values
            masked = client._mask_column_batch(values, dc_name, show_progress=False)

            # Create result series and restore nulls
            result = pd.Series(masked)
            result[null_mask] = None

            return result
        finally:
            client.close()

    return mask_udf
