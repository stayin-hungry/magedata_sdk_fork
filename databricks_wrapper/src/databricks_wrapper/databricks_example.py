"""
Complete Databricks example for MageData SDK
Demonstrates Delta Lake integration and best practices

This script is designed to run in a Databricks notebook.
"""

import logging
from databricks_wrapper import MageDataClient
from pyspark.sql.functions import current_timestamp, lit, col

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


def get_api_key():
    """
    Safely retrieve API key from Databricks secrets or environment
    """
    try:
        # Try Databricks secrets first (only works in Databricks environment)
        return dbutils.secrets.get("scope", "magedata_key")
    except NameError:
        # dbutils not available (not in Databricks)
        import os
        api_key = os.getenv('MAGEDATA_API_KEY')
        if not api_key:
            raise ValueError(
                "API key not found. Set MAGEDATA_API_KEY environment variable "
                "or configure Databricks secrets."
            )
        return api_key


def main():
    """Main anonymization workflow"""

    # Initialize client (use context manager for automatic cleanup)
    with MageDataClient(
        base_url="https://api.magedata.com",
        api_key=get_api_key(),
        max_workers=10,
        request_timeout=120,  # 2 minutes for large batches
        batch_size=1000
    ) as client:

        logger.info("Starting anonymization workflow")

        # Read source Delta table
        source_df = spark.table("main.raw_data.customers")
        source_count = source_df.count()
        logger.info(f"Source rows: {source_count:,}")

        # Apply WHERE clause (Spark predicate pushdown optimization)
        filtered_df = source_df.filter(
            (col("country") == "US") &
            (col("created_date") >= "2024-01-01")
        )
        filtered_count = filtered_df.count()
        logger.info(f"Filtered rows: {filtered_count:,}")

        # Anonymize (distributed processing across Spark executors)
        masked_df = client.anonymize_spark_dataframe(
            filtered_df,
            column_mappings={
                "first_name": "First Name",
                "last_name": "Last Name",
                "ssn": "SSN",
                "email": "Email Address",
                "phone": "Phone Number"
            }
        )

        # Add audit metadata
        masked_df = masked_df \
            .withColumn("_anonymized_at", current_timestamp()) \
            .withColumn("_source_table", lit("main.raw_data.customers")) \
            .withColumn("_anonymization_version", lit("0.1.0"))

        # Write to Delta Lake with proper settings
        logger.info("Writing anonymized data to Delta Lake")
        masked_df.write \
            .format("delta") \
            .mode("overwrite") \
            .option("overwriteSchema", "true") \
            .option("mergeSchema", "true") \
            .saveAsTable("main.masked_data.customers_anonymized")

        # Optimize Delta table for query performance
        logger.info("Optimizing Delta table")
        spark.sql("""
            OPTIMIZE main.masked_data.customers_anonymized
            ZORDER BY (country, created_date)
        """)

        # Analyze table for statistics
        spark.sql("ANALYZE TABLE main.masked_data.customers_anonymized COMPUTE STATISTICS")

        # Show statistics
        logger.info("=== Anonymization Complete ===")
        stats = client.get_stats()
        logger.info(f"Performance Statistics:")
        for key, value in stats.items():
            logger.info(f"  {key}: {value}")

        # Verify output
        output_count = spark.table("main.masked_data.customers_anonymized").count()
        logger.info(f"Output rows: {output_count:,}")

        if output_count == filtered_count:
            logger.info("✓ Row count matches - success!")
        else:
            logger.warning(f"✗ Row count mismatch: input={filtered_count:,}, output={output_count:,}")


# Alternative: Process in batches if dataset is very large
def batch_process_large_table():
    """
    Example of processing a very large table in batches to avoid memory issues
    """

    with MageDataClient(
        base_url="https://api.magedata.com",
        api_key=get_api_key(),
        max_workers=10
    ) as client:

        # Get distinct partitions
        partitions = spark.sql("""
            SELECT DISTINCT year, month
            FROM main.raw_data.customers
            ORDER BY year, month
        """).collect()

        logger.info(f"Processing {len(partitions)} partitions")

        for partition in partitions:
            year, month = partition.year, partition.month
            logger.info(f"Processing partition: year={year}, month={month}")

            # Read partition
            partition_df = spark.table("main.raw_data.customers") \
                .filter((col("year") == year) & (col("month") == month))

            # Anonymize
            masked_df = client.anonymize_spark_dataframe(
                partition_df,
                column_mappings={"ssn": "SSN", "email": "Email Address"}
            )

            # Write partition
            masked_df.write \
                .format("delta") \
                .mode("append") \
                .partitionBy("year", "month") \
                .saveAsTable("main.masked_data.customers_anonymized")

            logger.info(f"Completed partition: year={year}, month={month}")


if __name__ == "__main__":
    # Run main workflow
    main()

    # Uncomment to use batch processing instead
    # batch_process_large_table()
