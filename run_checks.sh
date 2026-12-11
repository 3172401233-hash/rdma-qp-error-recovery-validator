#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$ROOT"

mkdir -p artifacts

echo "== compileall =="
python3 -m compileall -q rdma_qp_recovery_validator tests validate.py

echo "== unittest =="
python3 -m unittest discover -s tests -v

echo "== deterministic acceptance =="
python3 -m rdma_qp_recovery_validator acceptance \
  --seed 81724 \
  --json artifacts/acceptance-report.json

echo "== real in-process guard benchmark =="
python3 -m rdma_qp_recovery_validator benchmark \
  --operations 1000 \
  --workers 8 \
  --seed 81724 \
  --json artifacts/benchmark.json

echo "All RDMA QP recovery checks completed."
