"""
This modules uses read/write to files given a specified format
    - The use of files leverages duckdb infrastructure so as to support querying (important)
    - The process will take place in memory
"""

from . import csv, parquet, stata, tab
