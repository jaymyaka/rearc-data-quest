#!/usr/bin/env bash
# One-command local rehearsal: ingestion (optional) + Spark pipeline +
# validation. Works on Jay's Mac (Homebrew Spark + uv-global Python) and
# on the VM copy (local_run/venv). No env vars to paste by hand.
#
# Usage:
#   ./scripts/run_local.sh            # Spark rehearsal + validation
#   ./scripts/run_local.sh --ingest   # also re-run ingestion first
#                                     # (skips unchanged files; needs
#                                     # the 'requests' package)
set -euo pipefail
cd "$(dirname "$0")/.."
REPO="$PWD"

# --- Pick a Python -------------------------------------------------------
if [ -x "$HOME/.local/uv-global/.venv/bin/python" ]; then
  PY="$HOME/.local/uv-global/.venv/bin/python"
elif [ -x "$REPO/local_run/venv/bin/python" ]; then
  PY="$REPO/local_run/venv/bin/python"
else
  PY="$(command -v python3)"
fi
echo "Python: $PY ($("$PY" --version 2>&1))"

# --- Pick a Spark --------------------------------------------------------
# Mac: Homebrew apache-spark. Its Python code needs Python 3.10+ and
# Java 17/21 (not 25), so pin JAVA_HOME to openjdk@21 when present.
if [ -d /opt/homebrew/opt/apache-spark/libexec ]; then
  export SPARK_HOME=/opt/homebrew/opt/apache-spark/libexec
  if [ -d /opt/homebrew/opt/openjdk@21/libexec/openjdk.jdk/Contents/Home ]; then
    export JAVA_HOME=/opt/homebrew/opt/openjdk@21/libexec/openjdk.jdk/Contents/Home
  fi
  PY4J="$(ls "$SPARK_HOME"/python/lib/py4j-*-src.zip 2>/dev/null | head -n 1)"
  export PYTHONPATH="$SPARK_HOME/python${PY4J:+:$PY4J}${PYTHONPATH:+:$PYTHONPATH}"
  echo "Spark:  $SPARK_HOME (Homebrew)"
else
  echo "Spark:  PySpark from the Python environment"
  # Linux: PySpark needs JAVA_HOME; find a JDK if it is not set.
  if [ -z "${JAVA_HOME:-}" ]; then
    for d in /usr/lib/jvm/java-17-openjdk-* /usr/lib/jvm/java-21-openjdk-* /usr/lib/jvm/*; do
      if [ -x "$d/bin/java" ]; then export JAVA_HOME="$d"; break; fi
    done
  fi
  if [ -z "${JAVA_HOME:-}" ] && ! command -v java >/dev/null 2>&1; then
    echo "ERROR: no Java found. Spark needs Java 17 or 21."
    echo "On the Mac this script uses Homebrew openjdk@21 automatically."
    echo "On Linux: install openjdk-17-jre-headless, then re-run."
    exit 1
  fi
fi
export PYSPARK_PYTHON="$PY"
export PYSPARK_DRIVER_PYTHON="$PY"

# --- Report the Spark version --------------------------------------------
# The pipeline code targets the Spark 4.3.0 Declarative Pipelines API.
# A different Spark is a different API surface, so say so loudly rather
# than failing later with a confusing decorator error.
SPARK_VER="$("$PY" -c 'import pyspark; print(pyspark.__version__)' 2>/dev/null || echo unknown)"
echo "Spark version: $SPARK_VER"
case "$SPARK_VER" in
  4.3.*) ;;
  *) echo "WARNING: this project is built and validated on Spark 4.3.x, found: $SPARK_VER" ;;
esac

# --- Optional ingestion re-run -------------------------------------------
if [ "${1:-}" = "--ingest" ]; then
  if "$PY" -c "import requests" 2>/dev/null; then
    echo "== Ingestion (unchanged files are skipped) =="
    REARC_LANDING_PATH="$REPO/local_run/landing" "$PY" src/ingestion/ingest.py
  else
    echo "SKIP ingestion: 'requests' is not installed in $PY"
    echo "Install it with:  uv pip install --python \"$PY\" requests"
    echo "Continuing with the data already landed in local_run/landing/."
  fi
fi

# --- Spark rehearsal + validation ----------------------------------------
echo "== Spark rehearsal (Bronze -> Silver -> Gold, SQL and PySpark) =="
"$PY" local_run/run_local_spark.py

echo "== Validation against independently computed answers =="
"$PY" scripts/validate_local_csv.py

echo
echo "Outputs: local_run/output/q1_sql.csv, q2_sql.csv, q3_sql.csv"
echo "         (+ q*_pyspark.csv and comparison.json)"
