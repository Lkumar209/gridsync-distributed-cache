#!/usr/bin/env bash
# Run the skewed-workload benchmark comparing GridSync vs Redis.
# Requires: running cluster on localhost:7000-7007 and Redis on localhost:6379

set -euo pipefail

REQUESTS="${1:-100000}"

echo "=== Uniform workload ==="
python bench/benchmark.py --mode both --requests "$REQUESTS"

echo ""
echo "=== Zipfian (skewed) workload ==="
python bench/benchmark.py --mode both --skew --requests "$REQUESTS"
