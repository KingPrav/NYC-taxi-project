#!/bin/bash
# EMR bootstrap action: runs on every node before Spark starts.
# EMR 7.x ships Python 3.9 with boto3; the jobs also need YAML, pandas and pyarrow
# (pandas for the summary tables and the DiD bootstrap on the driver).
set -euo pipefail
sudo python3 -m pip install --quiet "pyyaml>=6" "pandas>=2.0,<2.3" "pyarrow>=15,<18"
