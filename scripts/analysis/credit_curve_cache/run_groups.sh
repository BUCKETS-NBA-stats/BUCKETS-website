#!/usr/bin/env bash
# Fits the player share on off-ball group volume (space, partner, crash), one process per group.
# Method 3 without bootstrap: its point fits were unreliable for single play types, kept as a cross-check only.
cd "$(dirname "$0")/../../.."
export PYTHONIOENCODING=utf-8 OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1
LOG=scripts/analysis/credit_curve_cache
for k in space partner crash; do
  .venv/Scripts/python.exe -m scripts.analysis.credit_curve_fit --stage fit --keys $k --boot-m2 300 --boot-m3 0 > $LOG/fit_$k.log 2>&1 &
done
wait
echo "group fits done $(date)"
grep -h "OK\|Error\|Traceback" $LOG/fit_space.log $LOG/fit_partner.log $LOG/fit_crash.log
