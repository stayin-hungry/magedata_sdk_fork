"""
MageData SDK - Enhanced for Databricks
A Python SDK for data anonymization with Spark support and parallel processing.
"""

__version__ = "0.1.0"
__author__ = "Ananth Nagarajan"
__email__ = "ananth.nagarajan@virtusoptima.com"

from .magedata_client import MageDataClient, PerformanceStats

# Optional Spark UDF helper (requires PySpark)
try:
    from .spark_udfs import create_masking_udf
    __all__ = ["MageDataClient", "PerformanceStats", "create_masking_udf"]
except ImportError:
    # PySpark not available, skip UDF export
    __all__ = ["MageDataClient", "PerformanceStats"]
