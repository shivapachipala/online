
import os
import subprocess
import sys

# Get project directory
PROJECT_DIR = os.path.dirname(os.path.abspath(__file__))
SRC_DIR = os.path.join(PROJECT_DIR, "src")

# PySpark scripts in execution order
scripts = [
    "read_hdfs_data.py",
    "data_quality_check.py",
    "data_cleaning.py",
    "read_processed_data.py",
    "join_ecommerce_data.py",
    "revenue_aggregation.py",
    "read_revenue_reports.py"
]

# Execute each Spark application
for script in scripts:

    script_path = os.path.join(SRC_DIR, script)

    print("\n====================================")
    print("RUNNING:", script)
    print("====================================")

    command = [
        "spark-submit",
        "--master", "local[1]",
        "--deploy-mode", "client",
        script_path
    ]

    return_code = subprocess.call(command)

    if return_code != 0:
        print("FAILED:", script)
        sys.exit(return_code)

    print("COMPLETED:", script)

print("\n====================================")
print("ECOMMERCE PIPELINE COMPLETED SUCCESSFULLY")
print("====================================")

