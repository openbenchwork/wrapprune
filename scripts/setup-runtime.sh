#!/usr/bin/env bash
# Install pinned runtime dependencies under .runtime/ (ignored by git).
# Requires network access; no paid APIs. CPU/memory stay bounded by pinning
# local[1] Spark and single-threaded GDAL/DuckDB in the runners.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
mkdir -p .runtime

# Python environment + pinned packages (uv.lock)
uv sync --extra dev --extra sedona

# Java 17 (full JDK with jdk.incubator.vector, needed by Spark 4.1)
if [ ! -x .runtime/jdk/bin/java ]; then
  echo "Installing OpenJDK 17 into .runtime/jdk (conda-forge openjdk=17.0.13)..."
  conda create -y -p .runtime/jdk -c conda-forge --override-channels 'openjdk=17.0.13'
fi
.runtime/jdk/bin/java --list-modules | grep -q jdk.incubator.vector

# GDAL 3.12.4 with Arrow/Parquet driver
if [ ! -x .runtime/gdal/bin/python ]; then
  echo "Installing GDAL 3.12.4 into .runtime/gdal (conda-forge)..."
  conda create -y -p .runtime/gdal -c conda-forge --override-channels \
    'python=3.12' 'gdal=3.12.4' 'libgdal-arrow-parquet=3.12.4'
fi
.runtime/gdal/bin/python -c "from osgeo import gdal; print('GDAL', gdal.__version__)"

# DuckDB spatial extension into .runtime/duckdb
mkdir -p .runtime/duckdb
uv run python - <<'PY'
import duckdb, os
con = duckdb.connect(config={"extension_directory": os.path.abspath(".runtime/duckdb")})
try:
    con.execute("LOAD spatial")
except Exception:
    con.execute("INSTALL spatial")
    con.execute("LOAD spatial")
print(con.execute("SELECT extension_version FROM duckdb_extensions() WHERE extension_name='spatial'").fetchone())
con.close()
PY

# Predownload Spark Sedona jars into .runtime/ivy2 (Maven Central, pinned)
JAVA_HOME="$ROOT/.runtime/jdk" SPARK_LOCAL_IP=127.0.0.1 uv run python - <<'PY'
import os
from pyspark.sql import SparkSession
root = os.getcwd()
spark = (SparkSession.builder.master("local[1]").appName("wrapprune-setup")
    .config("spark.ui.enabled", "false").config("spark.driver.memory", "1500m")
    .config("spark.jars.ivy", os.path.join(root, ".runtime", "ivy2"))
    .config("spark.jars.packages", "org.apache.sedona:sedona-spark-shaded-4.1_2.13:1.9.1,org.datasyslab:geotools-wrapper:1.9.1-33.5")
    .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
    .config("spark.kryo.registrator", "org.apache.sedona.core.serde.SedonaKryoRegistrator")
    .getOrCreate())
print("Spark", spark.version)
spark.stop()
PY

echo "Runtime ready under $ROOT/.runtime"
