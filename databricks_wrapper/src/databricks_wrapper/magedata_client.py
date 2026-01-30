"""
MageData SDK Client - Enhanced for Databricks
Includes P0/P1 improvements: Spark support, batching, parallelization, retry logic
"""

import requests
import pandas as pd
import math
import time
import os
import logging
from typing import Dict, List, Optional, Any
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
from urllib.parse import urlparse

# Configure logging
logger = logging.getLogger(__name__)


@dataclass
class PerformanceStats:
    """Track performance metrics"""
    total_rows: int = 0
    total_api_calls: int = 0
    total_time_seconds: float = 0.0
    failed_batches: int = 0
    retry_count: int = 0
    api_call_times: List[float] = field(default_factory=list)

    def summary(self) -> Dict[str, Any]:
        return {
            "total_rows": self.total_rows,
            "total_api_calls": self.total_api_calls,
            "total_time_seconds": round(self.total_time_seconds, 2),
            "rows_per_second": round(self.total_rows / self.total_time_seconds, 2) if self.total_time_seconds > 0 else 0,
            "avg_api_call_ms": round(sum(self.api_call_times) / len(self.api_call_times) * 1000, 2) if self.api_call_times else 0,
            "failed_batches": self.failed_batches,
            "retry_count": self.retry_count
        }


class MageDataClient:
    """
    Client for MageData Anonymization API

    Supports both pandas and Spark DataFrames for Databricks integration
    """

    def __init__(
        self,
        base_url: Optional[str] = None,
        api_key: Optional[str] = None,
        max_workers: int = 5,
        request_timeout: int = 60,
        batch_size: int = 1000
    ):
        """
        Initialize the client

        Args:
            base_url: API endpoint (e.g., "https://api.magedata.com")
                     Falls back to MAGEDATA_BASE_URL environment variable
            api_key: Your API key
                    Falls back to MAGEDATA_API_KEY environment variable
            max_workers: Number of parallel API calls (default: 5)
            request_timeout: Timeout for API requests in seconds (default: 60)
            batch_size: Number of rows per API call (default: 1000, max: 1000)

        Raises:
            ValueError: If base_url or api_key is not provided and not in environment
        """
        # Get from environment if not provided
        self.base_url = (base_url or os.getenv('MAGEDATA_BASE_URL', '')).rstrip('/')
        self.api_key = api_key or os.getenv('MAGEDATA_API_KEY', '')

        # Validate inputs
        if not self.base_url:
            raise ValueError(
                "base_url is required. Provide it as argument or set MAGEDATA_BASE_URL environment variable"
            )
        if not self.api_key:
            raise ValueError(
                "api_key is required. Provide it as argument or set MAGEDATA_API_KEY environment variable"
            )

        # Validate base_url format
        try:
            parsed = urlparse(self.base_url)
            if not parsed.scheme or not parsed.netloc:
                raise ValueError(f"Invalid base_url format: {self.base_url}")
        except Exception as e:
            raise ValueError(f"Invalid base_url: {e}")

        # Validate batch_size
        if batch_size < 1 or batch_size > 1000:
            raise ValueError("batch_size must be between 1 and 1000")

        self.max_workers = max_workers
        self.request_timeout = request_timeout
        self.batch_size = batch_size
        self.stats = PerformanceStats()

        # Create persistent session for connection pooling
        self.session = requests.Session()
        self.session.headers.update({
            'Authorization': f'Bearer {self.api_key}',
            'Content-Type': 'application/json'
        })

        logger.info(f"Initialized MageDataClient with base_url={self.base_url}, max_workers={max_workers}")
    
    def anonymize_dataframe(
        self,
        df: pd.DataFrame,
        column_mappings: Dict[str, str],
        show_progress: bool = True,
        null_placeholder: str = "__NULL__"
    ) -> pd.DataFrame:
        """
        Anonymize pandas DataFrame

        Args:
            df: Input DataFrame
            column_mappings: {"column_name": "dc_name"}
            show_progress: Show progress bar
            null_placeholder: Placeholder for null values during processing (default: "__NULL__")

        Returns:
            DataFrame with masked columns
        """
        result_df = df.copy()
        start_time = time.time()

        logger.info(f"Starting anonymization of {len(df)} rows across {len(column_mappings)} columns")

        for col_name, dc_name in column_mappings.items():
            if col_name not in df.columns:
                logger.warning(f"Column '{col_name}' not found in DataFrame, skipping")
                continue

            # Handle nulls properly
            null_mask = result_df[col_name].isna()
            values = result_df[col_name].fillna(null_placeholder).astype(str).tolist()

            masked_values = self._mask_column_batch(values, dc_name, show_progress)

            # Restore nulls
            result_df[col_name] = masked_values
            result_df.loc[null_mask, col_name] = None

            logger.info(f"Anonymized column '{col_name}' with dc_name '{dc_name}'")

        self.stats.total_time_seconds = time.time() - start_time
        self.stats.total_rows = len(df)

        logger.info(f"Anonymization complete in {self.stats.total_time_seconds:.2f}s")

        return result_df
    
    def anonymize_spark_dataframe(
        self,
        spark_df,
        column_mappings: Dict[str, str],
        null_placeholder: str = "__NULL__"
    ):
        """
        Anonymize Spark DataFrame (for Databricks)

        This method processes data in a distributed manner using mapInPandas,
        which is more efficient and avoids serialization issues.

        Args:
            spark_df: PySpark DataFrame
            column_mappings: {"column_name": "dc_name"}
            null_placeholder: Placeholder for null values during processing

        Returns:
            PySpark DataFrame with masked columns

        Note:
            Progress bars are not shown in distributed Spark execution.
            Each partition is processed independently on executors.
        """
        if not self._has_pyspark():
            raise ImportError("PySpark not installed. Use anonymize_dataframe for pandas.")

        from pyspark.sql.types import StructType

        logger.info(f"Starting Spark DataFrame anonymization for {len(column_mappings)} columns")

        # Validate columns exist
        missing_cols = [col for col in column_mappings.keys() if col not in spark_df.columns]
        if missing_cols:
            logger.warning(f"Columns not found in DataFrame: {missing_cols}")
            column_mappings = {k: v for k, v in column_mappings.items() if k not in missing_cols}

        if not column_mappings:
            logger.warning("No valid columns to anonymize")
            return spark_df

        # Broadcast configuration to all executors
        base_url = self.base_url
        api_key = self.api_key
        max_workers = self.max_workers
        request_timeout = self.request_timeout
        batch_size = self.batch_size

        # Define schema (same as input)
        output_schema = spark_df.schema

        def anonymize_partition(iterator):
            """
            Process each partition independently.
            This function runs on Spark executors.
            """
            # Create a new client instance for this executor
            partition_client = MageDataClient(
                base_url=base_url,
                api_key=api_key,
                max_workers=max_workers,
                request_timeout=request_timeout,
                batch_size=batch_size
            )

            for pdf in iterator:
                # Process this partition's pandas DataFrame
                result_pdf = pdf.copy()

                for col_name, dc_name in column_mappings.items():
                    if col_name not in result_pdf.columns:
                        continue

                    # Handle nulls
                    null_mask = result_pdf[col_name].isna()
                    values = result_pdf[col_name].fillna(null_placeholder).astype(str).tolist()

                    # Mask values (no progress bar in distributed mode)
                    masked_values = partition_client._mask_column_batch(
                        values, dc_name, show_progress=False
                    )

                    # Apply masked values and restore nulls
                    result_pdf[col_name] = masked_values
                    result_pdf.loc[null_mask, col_name] = None

                yield result_pdf

        # Apply anonymization to all partitions
        result_df = spark_df.mapInPandas(anonymize_partition, schema=output_schema)

        logger.info("Spark DataFrame anonymization transformation applied (lazy evaluation)")

        return result_df
    
    def _mask_column_batch(
        self,
        values: List[str],
        dc_name: str,
        show_progress: bool = False
    ) -> List[str]:
        """
        Mask a batch of values with parallelization and retry logic

        Args:
            values: List of string values to mask
            dc_name: Data classification name
            show_progress: Whether to show progress bar

        Returns:
            List of masked values
        """
        num_batches = math.ceil(len(values) / self.batch_size)
        results: List[Optional[str]] = [None] * len(values)
        
        # Progress tracking
        progress = None
        if show_progress:
            try:
                from tqdm import tqdm
                progress = tqdm(total=num_batches, desc=f"Masking {dc_name}")
            except ImportError:
                pass
        
        # Parallel API calls
        with ThreadPoolExecutor(max_workers=self.max_workers) as executor:
            futures = {}

            for batch_idx in range(num_batches):
                start = batch_idx * self.batch_size
                end = min(start + self.batch_size, len(values))
                batch = values[start:end]

                future = executor.submit(
                    self._call_api_with_retry,
                    dc_name,
                    batch,
                    start
                )
                futures[future] = (start, end)

            # Collect results
            for future in as_completed(futures):
                start, end = futures[future]
                try:
                    batch_results = future.result()

                    # Map results back
                    for result in batch_results:
                        actual_idx = start + result["index"] - 1
                        if actual_idx < len(results):
                            results[actual_idx] = result["value"]

                    self.stats.total_api_calls += 1

                    if progress:
                        progress.update(1)

                except Exception as e:
                    self.stats.failed_batches += 1
                    logger.error(f"Batch [{start}:{end}] failed: {str(e)}")
                    # Fill with None to indicate failure
                    for i in range(start, end):
                        results[i] = None
        
        if progress:
            progress.close()
        
        return results
    
    def _call_api_with_retry(
        self,
        dc_name: str,
        values: List[str],
        offset: int,
        max_retries: int = 3
    ) -> List[Dict[str, Any]]:
        """
        Call API with exponential backoff retry logic

        Args:
            dc_name: Data classification name
            values: List of values to mask
            offset: Offset for batch tracking
            max_retries: Maximum number of retry attempts

        Returns:
            List of result dictionaries with 'index' and 'value' keys

        Raises:
            Exception: If all retries are exhausted
        """
        for attempt in range(max_retries):
            try:
                call_start = time.time()

                response = self.session.post(
                    f"{self.base_url}/api/anon/data",
                    json={"dc_name": dc_name, "values": values},
                    timeout=self.request_timeout
                )

                call_time = time.time() - call_start
                self.stats.api_call_times.append(call_time)

                if response.status_code == 200:
                    logger.debug(f"API call successful for dc_name={dc_name}, batch_size={len(values)}")
                    return response.json()["results"]

                elif response.status_code == 429:  # Rate limit
                    # Check for Retry-After header
                    retry_after = response.headers.get('Retry-After')
                    if retry_after:
                        try:
                            wait_time = int(retry_after)
                        except ValueError:
                            wait_time = 2 ** attempt
                    else:
                        wait_time = 2 ** attempt

                    logger.warning(f"Rate limited. Waiting {wait_time}s before retry {attempt + 1}/{max_retries}")
                    time.sleep(wait_time)
                    self.stats.retry_count += 1
                    continue

                else:
                    logger.error(f"API error: {response.status_code} - {response.text}")
                    response.raise_for_status()

            except requests.exceptions.Timeout:
                logger.warning(f"Request timeout on attempt {attempt + 1}/{max_retries}")
                if attempt == max_retries - 1:
                    raise Exception(f"Request timeout after {max_retries} retries")
                time.sleep(2 ** attempt)
                self.stats.retry_count += 1

            except requests.exceptions.RequestException as e:
                logger.warning(f"Request failed on attempt {attempt + 1}/{max_retries}: {str(e)}")
                if attempt == max_retries - 1:
                    raise Exception(f"API call failed after {max_retries} retries: {str(e)}")
                time.sleep(2 ** attempt)
                self.stats.retry_count += 1

        raise Exception("Max retries exceeded")
    
    def get_stats(self) -> Dict[str, Any]:
        """
        Get performance statistics

        Returns:
            Dictionary with performance metrics
        """
        return self.stats.summary()

    def reset_stats(self) -> None:
        """Reset performance statistics"""
        self.stats = PerformanceStats()
        logger.info("Performance statistics reset")

    def close(self) -> None:
        """Close the session and cleanup resources"""
        if hasattr(self, 'session'):
            self.session.close()
            logger.info("Session closed")

    def __enter__(self):
        """Context manager entry"""
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        """Context manager exit"""
        self.close()

    def __del__(self):
        """Cleanup on deletion"""
        self.close()

    @staticmethod
    def _has_pyspark() -> bool:
        """Check if PySpark is available"""
        try:
            import importlib.util
            return importlib.util.find_spec("pyspark") is not None
        except Exception:
            return False
