#!/bin/bash
# EMR bootstrap action: runs on every node before Spark starts.
# EMR 7.x ships Python 3.9 without these. The jobs need YAML, boto3 (to read the
# config from S3), pandas and pyarrow (summary tables, DiD bootstrap on the driver).
set -euo pipefail
sudo python3 -m pip install --quiet "pyyaml>=6" "boto3>=1.34" "pandas>=2.0,<2.3" "pyarrow>=15,<18"
