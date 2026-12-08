"""EMR step entry point: run one crisp job module with its usual arguments.

    spark-submit --py-files s3://<bucket>/code/crisp.zip s3://<bucket>/code/run_job.py \
        crisp.clean --config s3://<bucket>/code/configs/emr.yaml --set months=[2025-11]

Each job is the same module that runs on the laptop (python -m crisp.clean ...), so
local and cloud runs share one code path. crisp.zip comes from scripts/package.sh.
"""

import runpy
import sys

ALLOWED = {"crisp.clean", "crisp.train", "crisp.score", "crisp.did"}


def main() -> None:
    if len(sys.argv) < 2 or sys.argv[1] not in ALLOWED:
        raise SystemExit(f"usage: run_job.py <{'|'.join(sorted(ALLOWED))}> --config ... [--set k=v ...]")
    module = sys.argv[1]
    sys.argv = [module] + sys.argv[2:]
    runpy.run_module(module, run_name="__main__", alter_sys=True)


if __name__ == "__main__":
    main()
