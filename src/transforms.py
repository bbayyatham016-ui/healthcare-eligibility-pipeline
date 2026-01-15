from pyspark.sql import functions as F

# Standardized output schema
STANDARD_COLS = ["external_id", "first_name", "last_name", "dob", "email", "phone", "partner_code"]

# Normalize phone formats
def format_phone(col):

    digits = F.regexp_replace(F.trim(col.cast("string")), r"\D", "")
   
    return F.when(
        F.length(digits) == 10,
        F.concat_ws(
            "-",
            F.substring(digits, 1, 3),
            F.substring(digits, 4, 3),
            F.substring(digits, 7, 4),
        ),
    ).otherwise(F.lit(None))

# Standardized DOB format
def parse_dob(dob_col, cfg):

    dob_str = F.trim(dob_col.cast("string"))

    partner_fmt = cfg.get("date_format")
    fallback_formats = [
        "yyyy-MM-dd",
        "MM/dd/yyyy",
        "M/d/yyyy",
        "yyyy/MM/dd",
        "MM-dd-yyyy",
        "M-d-yyyy",
    ]

    parsed = F.lit(None).cast("date")
    if partner_fmt:
        parsed = F.to_date(dob_str, partner_fmt)

    for fmt in fallback_formats:
        candidate = F.to_date(dob_str, fmt)
        parsed = F.coalesce(parsed, candidate)

    return F.date_format(parsed, "yyyy-MM-dd")

# Standardized input format
def apply_transformations(df, cfg):

    df = (
        df.withColumn("external_id", F.when(F.col("external_id").isNull(), F.lit(None))
                                  .otherwise(F.trim(F.col("external_id"))))
          .withColumn("first_name", F.when(F.col("first_name").isNull(), F.lit(None))
                                  .otherwise(F.trim(F.col("first_name"))))
          .withColumn("last_name", F.when(F.col("last_name").isNull(), F.lit(None))
                                 .otherwise(F.trim(F.col("last_name"))))
          .withColumn("email", F.when(F.col("email").isNull(), F.lit(None))
                              .otherwise(F.trim(F.col("email"))))
          .withColumn("phone", F.when(F.col("phone").isNull(), F.lit(None))
                              .otherwise(F.trim(F.col("phone"))))
          .withColumn("dob", F.when(F.col("dob").isNull(), F.lit(None))
                            .otherwise(F.trim(F.col("dob"))))
    )


    df = (
        df.withColumn("first_name", F.when(F.col("first_name").isNull(), F.lit(None))
                                  .otherwise(F.initcap(F.col("first_name"))))
          .withColumn("last_name", F.when(F.col("last_name").isNull(), F.lit(None))
                                 .otherwise(F.initcap(F.col("last_name"))))
          .withColumn("email", F.when(F.col("email").isNull(), F.lit(None))
                              .otherwise(F.lower(F.col("email"))))
          .withColumn("email", F.when(F.trim(F.col("email")) == "", F.lit(None))
                            .otherwise(F.col("email")))
          .withColumn("phone", format_phone(F.col("phone")))
          .withColumn("partner_code", F.lit(cfg["partner_code"]))
          .withColumn("dob", parse_dob(F.col("dob"), cfg))
    )

    # Preserve Spark's corrupt record
    if "_corrupt_record" in df.columns:
        return df.select(*STANDARD_COLS, "_corrupt_record")

    return df.select(*STANDARD_COLS)
