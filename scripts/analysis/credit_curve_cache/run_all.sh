#!/usr/bin/env bash
# Runs the step-5 fits in parallel (one process per play type), the recovery test, then the report.
cd "$(dirname "$0")/../../.."
export PYTHONIOENCODING=utf-8 OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1
LOG=scripts/analysis/credit_curve_cache
for k in spotup offscreen handoff prrollman cut offrebound transition; do
  .venv/Scripts/python.exe -m scripts.analysis.credit_curve_fit --stage fit --keys $k --boot-m2 300 --boot-m3 20 > $LOG/fit_$k.log 2>&1 &
done
.venv/Scripts/python.exe -m scripts.analysis.credit_curve_fit --stage recovery > $LOG/recovery.log 2>&1 &
wait
echo "fits done $(date)"
grep -h "OK\|Error\|Traceback" $LOG/fit_*.log $LOG/recovery.log
.venv/Scripts/python.exe -m scripts.analysis.credit_curve_report 2>&1 | grep -v ScoringShare | tail -5
