**Healthcare Eligibility Pipeline (PySpark)**

**Overview**

This project implements a configuration-driven PySpark data pipeline that ingests healthcare eligibility files from multiple partners with different file formats and schemas, transforms them into a standardized dataset, and outputs a unified result for downstream consumption.

The solution is designed so that adding new partners requires only configuration changes, not code changes.

**Project Structure**

healthcare-eligibility-pipeline/
├── config/
│   └── partners.json
├── data/
│   ├── acme.txt
│   └── bettercare.csv
├── src/
│   ├── pipeline.py
│   ├── transforms.py
│   └── validation.py
├── output/
│   ├── unified_eligibility.parquet
│   └── rejected_rows.csv
└── README.md

**How to Run**

Prerequisites
- Python 3.9+
- PySpark
- pandas
- pyarrow (for Windows-safe Parquet export)

Install dependencies
pip install pyspark pandas pyarrow

Run the pipeline
From the project root:
- py -3.11 src/pipeline.py

The pipeline resolves all paths relative to the project root, so it can be run from any working directory.

**Output**

***Unified Eligibility Dataset***
Path: output/unified_eligibility.parquet

Schema:
- external_id
- first_name
- last_name
- dob (ISO-8601: YYYY-MM-DD)
- email
- phone (XXX-XXX-XXXX)
- partner_code

This dataset contains only valid, standardized records.

***Rejected Records***
Path: output/rejected_rows.csv

Contains records that failed validation, along with a rejection_reason:
- missing_external_id
- invalid_dob
- malformed_row
- Rejected records are preserved for auditability and debugging without interrupting the pipeline.
- Configuration-Driven Ingestion

Partner-specific ingestion rules are defined in config/partners.json, including:
- File path
- Delimiter
- Header presence
- Column mappings (partner → standard)
- Date format
- Partner code

Example configuration
{
  "file_path": "data/acme.txt",
  "delimiter": "|",
  "partner_code": "ACME",
  "column_mapping": {
    "MBI": "external_id",
    "FNAME": "first_name",
    "LNAME": "last_name"
  },
  "date_format": "MM/dd/yyyy"
}

**How to Add a New Partner**

For Adding the New Partner:
- Add a new partner entry to partners.json with delimiter, column mappings, date format, and partner code.
- Place the partner file in the data/ directory.
- Run the pipeline.
- No code changes are required.

**Validation & Error Handling**

The pipeline includes robust validation and error handling:
- Missing external_id records are flagged and excluded.
- Invalid date formats are detected during parsing.
- Malformed rows are handled gracefully using Spark permissive mode and structural heuristics.
- Invalid records are isolated with explicit rejection reasons.
- The pipeline never fails due to bad input data.

**Design Notes**

 All ingestion, transformation, and validation logic is implemented using PySpark to ensure scalability.
- Pandas and PyArrow are used only for the final output write step to ensure reliable Parquet generation on Windows environments, where native Spark writes can be inconsistent due to Hadoop NativeIO dependencies.
- The provided sample data is small, making the Spark-to-Pandas conversion safe for this assignment.
- In production or Linux-based environments, the same pipeline can write directly using Spark (`DataFrame.write.parquet`) without changing the core processing logic.

**Summary**

This solution demonstrates:
Configuration-driven ingestion
- Clean data standardization
- Explicit validation and error handling
- Production-style structure and readability