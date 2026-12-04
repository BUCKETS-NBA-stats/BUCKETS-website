#!/usr/bin/env bash
# Regenerates the step 5 result docs in dependency order (options writes the cache the examples read).
cd "$(dirname "$0")/../../.."
export PYTHONIOENCODING=utf-8
for s in volume_credit_options volume_credit_examples volume_credit_checks volume_credit_groups credit_curve_report; do
  echo "== $s"
  .venv/Scripts/python.exe -m scripts.analysis.$s 2>&1 | grep -E "^\[OK\]|Error|Traceback|line [0-9]" | grep -v ScoringShare
done
