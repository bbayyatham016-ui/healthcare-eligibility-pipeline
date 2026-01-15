from pyspark.sql import functions as F

def add_rejection_reason(df):
    if "rejection_reason" not in df.columns:
        df = df.withColumn("rejection_reason", F.lit(None).cast("string"))

    # 1) Malformed row via Spark corrupt record
    if "_corrupt_record" in df.columns:
        df = df.withColumn(
            "rejection_reason",
            F.when(
                F.col("rejection_reason").isNull() & F.col("_corrupt_record").isNotNull(),
                F.lit("malformed_row")
            ).otherwise(F.col("rejection_reason"))
        )

    # 1b) Short-row heuristic (BC-004,Bad,Row)
    df = df.withColumn(
        "rejection_reason",
        F.when(
            F.col("rejection_reason").isNull()
            & F.col("external_id").isNotNull()
            & (F.trim(F.col("external_id")) != "")
            & F.col("first_name").isNotNull()
            & F.col("last_name").isNotNull()
            & F.col("dob").isNull()
            & F.col("email").isNull()
            & F.col("phone").isNull(),
            F.lit("malformed_row")
        ).otherwise(F.col("rejection_reason"))
    )

    # 2) external_id required
    df = df.withColumn(
        "rejection_reason",
        F.when(
            F.col("rejection_reason").isNull()
            & (F.col("external_id").isNull() | (F.trim(F.col("external_id")) == "")),
            F.lit("missing_external_id")
        ).otherwise(F.col("rejection_reason"))
    )

    # 2b) Broader malformed detection (avoid using email since it may be optional)
    core_missing = (
        F.col("first_name").isNull().cast("int") +
        F.col("last_name").isNull().cast("int") +
        F.col("dob").isNull().cast("int") +
        F.col("phone").isNull().cast("int")
    )

    df = df.withColumn(
        "rejection_reason",
        F.when(
            F.col("rejection_reason").isNull()
            & F.col("external_id").isNotNull()
            & (F.trim(F.col("external_id")) != "")
            & (core_missing >= 2),
            F.lit("malformed_row")
        ).otherwise(F.col("rejection_reason"))
    )

    # 3) invalid dob
    df = df.withColumn(
        "rejection_reason",
        F.when(
            F.col("rejection_reason").isNull() & F.col("dob").isNull(),
            F.lit("invalid_dob")
        ).otherwise(F.col("rejection_reason"))
    )

    return df


def split_valid_rejected(df):
    rejected = df.filter(F.col("rejection_reason").isNotNull())
    valid = df.filter(F.col("rejection_reason").isNull()).drop("rejection_reason")

    if "_corrupt_record" in df.columns:
        valid = valid.drop("_corrupt_record")
        # keep _corrupt_record in rejected for debugging

    return valid, rejected
