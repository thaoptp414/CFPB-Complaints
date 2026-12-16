import argparse
import os
import time
from datetime import datetime

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark import StorageLevel


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", default="du_lieu/complaints.csv")
    parser.add_argument("--output", default="ket_qua")
    args = parser.parse_args()

    total_start = time.time()
    os.makedirs(args.output, exist_ok=True)

    spark = (
        SparkSession.builder
        .appName("BFF4030_K234141677")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.adaptive.enabled", "true")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    print("=" * 65)
    print("JOB CHÍNH - KN11: PHÂN TÍCH KÊNH GỬI KHIẾU NẠI CFPB")
    print("=" * 65)
    print(f"File dau vao: {args.input}")
    print(f"Thu muc ket qua: {args.output}")

    # 1. Đọc dữ liệu và chi gữi 4 cột theo yêu cầu KN11
    df_raw = (
        spark.read
        .option("header", True)
        .option("inferSchema", False)
        .option("mode", "PERMISSIVE")
        .csv(args.input)
        .select(
            F.col("Date received").alias("ngay_goc"),
            F.col("Submitted via").alias("kenh_goc"),
            F.col("Product").alias("san_pham_goc"),
            F.col("Company response to consumer").alias("ket_qua_goc")
        )
    )

    # 2. Chuẩn hóa dữ liệu
    df_parsed = (
        df_raw
        .withColumn("ngay_chuan", F.to_date("ngay_goc", "yyyy-MM-dd"))
        .withColumn("kenh_gui", F.lower(F.trim("kenh_goc")))
        .withColumn("san_pham", F.trim("san_pham_goc"))
        .withColumn("ket_qua", F.trim("ket_qua_goc"))
        .withColumn("nam", F.year("ngay_chuan"))
    )

    for col_name in ["kenh_gui", "san_pham", "ket_qua"]:
        df_parsed = df_parsed.withColumn(
            col_name,
            F.when(F.col(col_name) == "", None).otherwise(F.col(col_name))
        )

    # 3. Audit số dòng trong một phép tổng hợp
    audit = df_parsed.agg(
        F.count("*").alias("so_dong_ban_dau"),
        F.sum(
            F.when(
                F.col("ngay_chuan").isNotNull() & (F.col("nam") >= 2012), 1
            ).otherwise(0)
        ).alias("so_dong_tu_2012"),
        F.sum(
            F.when(
                (F.col("nam") >= 2012)
                & F.col("ngay_chuan").isNotNull()
                & F.col("kenh_gui").isNotNull()
                & F.col("san_pham").isNotNull()
                & F.col("ket_qua").isNotNull(),
                1
            ).otherwise(0)
        ).alias("so_dong_sau_lam_sach")
    )

    print("\nBANG KIEM TOAN DU LIEU:")
    audit.show(truncate=False)
    audit.coalesce(1).write.mode("overwrite").option(
        "header", True
    ).csv(os.path.join(args.output, "data_audit"))

    df_clean = (
        df_parsed
        .filter(
            (F.col("nam") >= 2012)
            & F.col("ngay_chuan").isNotNull()
            & F.col("kenh_gui").isNotNull()
            & F.col("san_pham").isNotNull()
            & F.col("ket_qua").isNotNull()
        )
        .select("ngay_chuan", "nam", "kenh_gui", "san_pham", "ket_qua")
    )

    print("\nDU LIEU SAU LAM SACH - 5 DONG MAU:")
    df_clean.show(5, truncate=False)

    # 4. Benchmark cache tren hai cot nho, tranh cache toan bo du lieu
    print("\nBENCHMARK: SO SANH CACHE")
    benchmark_df = df_clean.select("nam", "kenh_gui")

    start = time.time()
    benchmark_df.groupBy("nam", "kenh_gui").count().count()
    no_cache_time = time.time() - start

    start = time.time()
    benchmark_df.persist(StorageLevel.MEMORY_AND_DISK)
    benchmark_df.count()
    cache_materialize_time = time.time() - start

    start = time.time()
    benchmark_df.groupBy("nam", "kenh_gui").count().count()
    cache_query_time = time.time() - start

    benchmark_df.unpersist()

    benchmark = spark.createDataFrame(
        [
            ("Khong cache", round(no_cache_time, 3)),
            ("Nap cache", round(cache_materialize_time, 3)),
            ("Truy van sau cache", round(cache_query_time, 3)),
            ("Tong thoi gian co cache",
             round(cache_materialize_time + cache_query_time, 3))
        ],
        ["phuong_phap", "thoi_gian_giay"]
    )
    benchmark.show(truncate=False)
    benchmark.coalesce(1).write.mode("overwrite").option(
        "header", True
    ).csv(os.path.join(args.output, "benchmark_cache"))

    # 5. Tính tỷ trọng kênh gửi theo năm bằng Window
    annual_count = (
        df_clean.groupBy("nam", "kenh_gui")
        .agg(F.count("*").alias("so_luong"))
    )

    window_year = Window.partitionBy("nam")
    annual_share = (
        annual_count
        .withColumn("tong_trong_nam", F.sum("so_luong").over(window_year))
        .withColumn(
            "ty_trong",
            F.round(F.col("so_luong") / F.col("tong_trong_nam") * 100, 4)
        )
        .orderBy("nam", F.desc("so_luong"))
    )

    print("\nTY TRONG KENH GUI THEO NAM:")
    annual_share.show(100, truncate=False)
    annual_share.write.mode("overwrite").partitionBy("nam").parquet(
        os.path.join(args.output, "ty_trong_kenh_theo_nam")
    )

    # 6. Crosstab giữa kênh gửi và kết quả xử lý
    crosstab = df_clean.stat.crosstab("kenh_gui", "ket_qua")
    print("\nCROSSTAB KENH GUI VA KET QUA:")
    crosstab.show(100, truncate=False)
    crosstab.coalesce(1).write.mode("overwrite").option(
        "header", True
    ).csv(os.path.join(args.output, "crosstab_kenh_ket_qua"))

    # 7. Baseline cố định theo cơ cấu kênh gửi năm 2012
    max_data_year = df_clean.agg(F.max("nam").alias("max_nam")).first()["max_nam"]
    latest_complete_year = min(max_data_year, datetime.now().year - 1)

    if latest_complete_year <= 2012:
        raise ValueError("Khong co du lieu nam sau 2012 de so sanh baseline.")

    baseline = (
        annual_share.filter(F.col("nam") == 2012)
        .select(
            "kenh_gui",
            F.col("ty_trong").alias("ty_trong_baseline")
        )
    )

    comparison_years = (
        annual_share
        .filter(
            (F.col("nam") > 2012)
            & (F.col("nam") <= latest_complete_year)
        )
        .select("nam").distinct()
    )
    all_channels = df_clean.select("kenh_gui").distinct()
    year_channel_grid = comparison_years.crossJoin(all_channels)

    comparison = (
        year_channel_grid
        .join(
            annual_share.select("nam", "kenh_gui", "ty_trong"),
            ["nam", "kenh_gui"], "left"
        )
        .join(baseline, "kenh_gui", "left")
        .fillna(0, subset=["ty_trong", "ty_trong_baseline"])
        .withColumn(
            "sai_lech_tuyet_doi",
            F.abs(F.col("ty_trong") - F.col("ty_trong_baseline"))
        )
        .orderBy("nam", "kenh_gui")
    )

    print("\nSO SANH VOI BASELINE NAM 2012:")
    comparison.show(100, truncate=False)
    comparison.coalesce(1).write.mode("overwrite").option(
        "header", True
    ).csv(os.path.join(args.output, "baseline_chi_tiet"))

    mae_by_year = (
        comparison.groupBy("nam")
        .agg(F.round(F.avg("sai_lech_tuyet_doi"), 4).alias("MAE"))
        .orderBy("nam")
    )
    print("\nMAE THEO NAM:")
    mae_by_year.show(100, truncate=False)
    mae_by_year.coalesce(1).write.mode("overwrite").option(
        "header", True
    ).csv(os.path.join(args.output, "baseline_mae_theo_nam"))

    print(f"\nNam du lieu cuoi cung: {max_data_year}")
    print(f"Nam hoan chinh cuoi cung so sanh: {latest_complete_year}")
    print(f"TONG THOI GIAN JOB: {time.time() - total_start:.2f} giay")
    print("JOB HOAN TAT.")

    spark.stop()


if __name__ == "__main__":
    main()
