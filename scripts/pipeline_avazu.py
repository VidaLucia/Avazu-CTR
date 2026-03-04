import argparse
from pyspark.sql import SparkSession, functions as F, types as T, Window

AVAZU_COLS = [
    "id","hour","C1","banner_pos",
    "site_id","site_domain","site_category",
    "app_id","app_domain","app_category",
    "device_id","device_ip","device_model",
    "device_type","device_conn_type",
    "C14","C15","C16","C17","C18","C19","C20","C21"
]

NUMERIC_LIKE = ["banner_pos","device_type","device_conn_type","C14","C15","C16","C17","C18","C19","C20","C21"]
CATEGORICAL = [c for c in AVAZU_COLS if c not in ("hour",) + tuple(NUMERIC_LIKE)]

def build_spark(app_name: str, shuffle_partitions: int) -> SparkSession:
    return (
        SparkSession.builder
        .appName(app_name)
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.hadoop.fs.defaultFS", "file:///")
        .config("spark.sql.warehouse.dir", "file:/tmp/spark-warehouse")
        .config("spark.driver.extraJavaOptions", "-Djava.security.manager=allow")
        .config("spark.executor.extraJavaOptions", "-Djava.security.manager=allow")
        .config("spark.sql.autoBroadcastJoinThreshold", "-1")
        .getOrCreate()
    )

def read_avazu_csv(spark: SparkSession, path: str):
    schema = T.StructType([T.StructField(c, T.StringType(), True) for c in AVAZU_COLS])
    df = (
        spark.read
        .option("header", "true")
        .schema(schema)
        .csv(path)
    )
    return df.withColumn("row_id", F.monotonically_increasing_id())

def clean(df):
    df = df.withColumn("ts", F.expr("try_to_timestamp(hour, 'yyMMddHH')"))
    df = df.withColumn("dt", F.to_date(F.col("ts")))

    for c in AVAZU_COLS:
        if c not in NUMERIC_LIKE and c != "hour":
            df = df.withColumn(
                c,
                F.when(F.trim(F.col(c)) == "", F.lit(None)).otherwise(F.trim(F.col(c)))
            )

    for c in NUMERIC_LIKE:
        df = df.withColumn(c, F.col(c).cast("int"))

    df = df.filter(F.col("ts").isNotNull())

    df = df.dropDuplicates(["id"])

    if "click" in df.columns:
        df = df.withColumn(
            "event_type",
            F.when(F.col("click").cast("int") == 1, F.lit("click")).otherwise(F.lit("impression"))
        )
    else:
        df = df.withColumn("event_type", F.lit("impression"))

    return df

def sessionize(df, gap_minutes: int = 30):
    w = Window.partitionBy("device_id").orderBy("ts")

    prev_ts = F.lag("ts").over(w)
    gap_seconds = F.col("ts").cast("long") - prev_ts.cast("long")

    is_new = (
        F.when(prev_ts.isNull(), F.lit(1))
         .when(gap_seconds > F.lit(gap_minutes * 60), F.lit(1))
         .otherwise(F.lit(0))
    )

    session_num = F.sum(is_new).over(w)
    session_id = F.concat_ws("-", F.col("device_id"), F.lpad(session_num.cast("string"), 6, "0"))

    events = df.withColumn("session_id", session_id)

    sessions = (
        events.groupBy("dt", "device_id", "session_id")
        .agg(
            F.min("ts").alias("session_start"),
            F.max("ts").alias("session_end"),
            F.count(F.lit(1)).alias("events_in_session"),
            F.sum(F.when(F.col("event_type") == "impression", 1).otherwise(0)).alias("impressions"),
            F.sum(F.when(F.col("event_type") == "click", 1).otherwise(0)).alias("clicks"),
            F.sum(F.col("p_click")).alias("expected_clicks"),
        )
        .withColumn(
            "expected_ctr_session",
            F.when(F.col("impressions") == 0, F.lit(0.0))
             .otherwise(F.col("expected_clicks") / F.col("impressions"))
        )
        .withColumn(
            "session_minutes",
            (F.col("session_end").cast("long") - F.col("session_start").cast("long")) / 60.0
        )
    )

    return events, sessions

def build_kpis(df):
    df = df.withColumn(
        "banner_bucket",
        F.when(F.col("banner_pos").isNull(), F.lit("null"))
         .when(F.col("banner_pos") == 0, F.lit("0"))
         .when(F.col("banner_pos") <= 2, F.lit("1-2"))
         .otherwise(F.lit("3+"))
    )

    df = df.withColumn("site_hash_bucket", (F.abs(F.xxhash64(F.col("site_id"))) % 128).cast("int"))
    df = df.withColumn("app_hash_bucket", (F.abs(F.xxhash64(F.col("app_id"))) % 128).cast("int"))

    daily = (
    df.groupBy("dt", "C1", "banner_bucket", "site_hash_bucket", "app_hash_bucket", "device_type", "device_conn_type")
    .agg(
        F.count(F.lit(1)).alias("impressions"),
        F.sum(F.col("p_click")).alias("expected_clicks"),
        F.countDistinct("device_id").alias("unique_devices"),
        F.countDistinct("device_ip").alias("unique_ips"),
    )
    .withColumn(
        "expected_ctr",
        F.when(F.col("impressions") == 0, F.lit(0.0))
         .otherwise(F.col("expected_clicks") / F.col("impressions"))
    )
)

    hourly = (
    df.groupBy(F.date_trunc("hour", F.col("ts")).alias("ts_hour"))
    .agg(
        F.count(F.lit(1)).alias("impressions"),
        F.sum(F.col("p_click")).alias("expected_clicks"),
        F.countDistinct("device_id").alias("unique_devices"),
    )
    .withColumn(
        "expected_ctr",
        F.when(F.col("impressions") == 0, F.lit(0.0))
         .otherwise(F.col("expected_clicks") / F.col("impressions"))
    )
)
    return daily, hourly

def read_submission(spark: SparkSession, path: str):
    schema = T.StructType([
        T.StructField("id", T.StringType(), True),
        T.StructField("p_click", T.StringType(), True),
    ])
    sub = (
        spark.read
        .option("header", "true")
        .schema(schema)
        .csv(path)
    )

    sub = sub.withColumn("p_click", F.col("p_click").cast("double"))
    sub = sub.withColumn(
        "p_click",
        F.when(F.col("p_click").isNull(), F.lit(None))
         .when(F.col("p_click") < 0, F.lit(0.0))
         .when(F.col("p_click") > 1, F.lit(1.0))
         .otherwise(F.col("p_click"))
    )
    return sub

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--input", required=True, help="Path to Avazu CSV (unlabeled or train)")
    ap.add_argument("--out", required=True, help="Output base folder")
    ap.add_argument("--shuffle", type=int, default=64)
    ap.add_argument("--sample", type=float, default=0.0, help="fraction, e.g. 0.01")
    ap.add_argument("--submission", default="", help="Optional path to sampleSubmission.csv (id,click prob)")

    args = ap.parse_args()

    spark = build_spark("avazu-ads-analytics-pipeline", args.shuffle)

    raw = read_avazu_csv(spark, args.input)
    if args.sample and args.sample > 0:
        raw = raw.sample(False, args.sample, seed=42)

    raw.write.mode("overwrite").parquet(f"{args.out}/bronze/avazu_raw")

    silver = clean(raw)
    if args.submission:
        sub = read_submission(spark, args.submission)

        sub = sub.repartition("id")           
        silver = silver.repartition("id")     

        silver = (
            silver.join(sub, on="id", how="left")
                .withColumn("p_click", F.coalesce(F.col("p_click"), F.lit(0.0)))
        )
    else:
        silver = silver.withColumn("p_click", F.lit(0.0))
    silver.write.mode("overwrite").partitionBy("dt").parquet(f"{args.out}/silver/events_clean")

    events, sessions = sessionize(silver, gap_minutes=30)
    sessions.repartition("dt").write.mode("overwrite").partitionBy("dt").parquet(f"{args.out}/gold/sessions")

    daily, hourly = build_kpis(events)
    daily.repartition("dt").write.mode("overwrite").partitionBy("dt").parquet(f"{args.out}/gold/kpi_daily")
    hourly.write.mode("overwrite").parquet(f"{args.out}/gold/kpi_hourly")

    print("=== QUICK STATS ===")
    print("silver rows:", silver.count())
    print("sessions rows:", sessions.count())
    print("daily rows:", daily.count())
    print("hourly rows:", hourly.count())
    silver.select(F.min("dt").alias("min_dt"), F.max("dt").alias("max_dt")).show()

    spark.stop()

if __name__ == "__main__":
    main()