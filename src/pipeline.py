import os
import json
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from transforms import apply_transformations
from validation import add_rejection_reason, split_valid_rejected

# Run from any working directory by resolving paths from project root
PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CONFIG_PATH = os.path.join(PROJECT_ROOT, "config", "partners.json")
OUTPUT_DIR = os.path.join(PROJECT_ROOT, "output")
os.makedirs(OUTPUT_DIR, exist_ok=True)

spark = (
    SparkSession.builder
    .appName("BoldEligibilityPipeline")
    .config("spark.hadoop.io.native.lib.available", "false")
    .config("spark.hadoop.fs.file.impl", "org.apache.hadoop.fs.LocalFileSystem")
    .config("spark.hadoop.fs.AbstractFileSystem.file.impl", "org.apache.hadoop.fs.local.LocalFs")
    .config("spark.sql.warehouse.dir", "file:///C:/tmp/spark-warehouse")
    .getOrCreate()
)

# Load partner configuration
with open(CONFIG_PATH, "r", encoding="utf-8") as f:
    partners = json.load(f)

unified_valid = None
all_rejected = None

for partner_name, cfg in partners.items():
    # Read partner input file
    file_path = os.path.join(PROJECT_ROOT, cfg["file_path"])
    
    df = (
        spark.read
        .option("header", str(cfg.get("has_header", True)).lower())
        .option("sep", cfg["delimiter"])
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", "_corrupt_record")
        .csv(file_path)
    )

    # Map partner columns to canonical names
    for src, tgt in cfg["column_mapping"].items():
        if src in df.columns:
            df = df.withColumnRenamed(src, tgt)

    
    canonical_cols = list(dict.fromkeys(cfg["column_mapping"].values()))

    
    for c in canonical_cols:
        if c not in df.columns:
            df = df.withColumn(c, F.lit(None).cast("string"))

    
    if "_corrupt_record" in df.columns:
        df = df.select(*canonical_cols, "_corrupt_record")
    else:
        df = df.select(*canonical_cols)

    
    df = apply_transformations(df, cfg)

    
    df = add_rejection_reason(df)
    valid, rejected = split_valid_rejected(df)

    
    unified_valid = valid if unified_valid is None else unified_valid.unionByName(valid)

    
    all_rejected = (
        rejected if all_rejected is None
        else all_rejected.unionByName(rejected, allowMissingColumns=True)
    )

# Guard if nothing valid was produced
if unified_valid is None:
    raise RuntimeError("No valid records produced. Check input files and validation rules.")


unified_valid.show(truncate=False)

# Use Pandas/PyArrow for Windows-safe Parquet output
try:
    import pandas as pd 
    import pyarrow  
except Exception as e:
    raise RuntimeError(
        "Missing dependency for Parquet export. Install:\n"
        "  py -3.11 -m pip install pandas pyarrow\n"
    ) from e

out_path = os.path.join(OUTPUT_DIR, "unified_eligibility.parquet")
rej_path = os.path.join(OUTPUT_DIR, "rejected_rows.csv")


if os.path.isdir(out_path):
    import shutil
    shutil.rmtree(out_path, ignore_errors=True)

unified_valid.toPandas().to_parquet(out_path, index=False)
print(f"Wrote: {out_path}")


if all_rejected is not None and all_rejected.count() > 0:
    all_rejected.toPandas().to_csv(rej_path, index=False)
    print(f"Wrote: {rej_path}")

spark.stop()
