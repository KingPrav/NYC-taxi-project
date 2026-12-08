#!/bin/bash
# Build dist/crisp.zip: the crisp package (code + reference CSVs) for spark-submit
# --py-files. Run it before `terraform apply`, which uploads the zip to S3.
set -euo pipefail
cd "$(dirname "$0")/.."
rm -rf dist && mkdir -p dist
(cd src && zip -qr ../dist/crisp.zip crisp -x '*/__pycache__/*' '*.pyc')
echo "built dist/crisp.zip ($(du -h dist/crisp.zip | cut -f1))"
