"""
ASSIGNMENT 2: Sales Data Processing and Business Intelligence Using Spark DataFrames
Sorted cleanly in order: Task 1 through Task 7.

Usage:
  python sales_dataframe_bi.py
  python sales_dataframe_bi.py --keep-ui   # Keeps http://localhost:4040 open for screenshots
"""

import sys
import time
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

USD_TO_INR = 84.0


def main() -> None:
    keep_ui = "--keep-ui" in sys.argv[1:]
    kaggle_csv = Path("Sample - Superstore.csv")
    csv_path = str(kaggle_csv) if kaggle_csv.exists() else "retail_sales_transactions.csv"

    spark = (
        SparkSession.builder.appName("Sales Data Processing & BI Using Spark DataFrames")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        # ====================================================================
        # TASK 1 & TASK 2: Load CSV Dataset into a Spark DataFrame
        # ====================================================================
        print("\n=== TASK 1 & 2: Load Retail Sales CSV into Spark DataFrame ===")
        print(f"Using dataset: {csv_path}")

        src_df = (
            spark.read.option("header", "true")
            .option("inferSchema", "true")
            .option("quote", '"')
            .option("escape", '"')
            .option("encoding", "ISO-8859-1")
            .option("emptyValue", None)
            .csv(csv_path)
        )

        if {"Order ID", "Product Name", "Category", "City", "Quantity", "Sales", "Order Date"}.issubset(set(src_df.columns)):
            raw_df = src_df.select(
                F.col("Order ID").cast("string").alias("Transaction_ID"),
                F.col("Product Name").cast("string").alias("Product_Name"),
                F.col("Category").cast("string").alias("Category"),
                F.col("City").cast("string").alias("Store_Location"),
                F.col("Quantity").cast("int").alias("Quantity_Sold"),
                F.when(
                    (F.col("Quantity").cast("double") > 0) & F.col("Sales").isNotNull(),
                    F.round((F.col("Sales").cast("double") / F.col("Quantity").cast("double")) * F.lit(USD_TO_INR), 2),
                ).alias("Unit_Price"),
                F.col("Order Date").cast("string").alias("Transaction_Date"),
            )
        else:
            raw_df = src_df

        raw_df.show(5, truncate=False)

        # ====================================================================
        # TASK 3: Core DataFrame Operations (3.1 - 3.7)
        # ====================================================================
        print("\n=== TASK 3.1: Schema and Structure ===")
        raw_df.printSchema()
        print(f"Rows: {raw_df.count()} | Columns: {len(raw_df.columns)}")

        print("\n=== TASK 3.2: Identify Missing or Invalid Values ===")
        parsed_df = raw_df.withColumn(
            "Parsed_Date",
            F.coalesce(
                F.to_date("Transaction_Date", "M/d/yyyy"),
                F.to_date("Transaction_Date", "yyyy-MM-dd"),
                F.to_date("Transaction_Date", "dd-MM-yyyy"),
            ),
        )
        invalid_cond = (
            F.col("Transaction_ID").isNull()
            | F.col("Product_Name").isNull() | (F.trim("Product_Name") == "")
            | F.col("Category").isNull() | (F.trim("Category") == "")
            | F.col("Store_Location").isNull() | (F.trim("Store_Location") == "")
            | F.col("Quantity_Sold").isNull() | (F.col("Quantity_Sold") <= 0)
            | F.col("Unit_Price").isNull() | (F.col("Unit_Price") <= 0)
            | F.col("Parsed_Date").isNull()
        )
        invalid_df = parsed_df.filter(invalid_cond).drop("Parsed_Date")
        print(f"Missing / Invalid Rows Found: {invalid_df.count()}")
        invalid_df.show(truncate=False)

        clean_df = parsed_df.filter(~invalid_cond).drop("Transaction_Date").withColumnRenamed("Parsed_Date", "Transaction_Date")

        print("\n=== TASK 3.3: Total Sales Amount per Transaction ===")
        sales_df = clean_df.withColumn("Total_Sales", F.round(F.col("Quantity_Sold") * F.col("Unit_Price"), 2))
        sales_df.select("Transaction_ID", "Product_Name", "Quantity_Sold", "Unit_Price", "Total_Sales").show(10, truncate=False)

        print("\n=== TASK 3.4: Total Revenue by Product Category ===")
        sales_df.groupBy("Category").agg(
            F.count("Transaction_ID").alias("Orders"),
            F.round(F.sum("Total_Sales"), 2).alias("Total_Revenue_INR"),
        ).orderBy(F.desc("Total_Revenue_INR")).show(truncate=False)

        print("\n=== TASK 3.5: Top 5 Best-Selling Products ===")
        sales_df.groupBy("Product_Name", "Category").agg(
            F.sum("Quantity_Sold").alias("Units_Sold"),
            F.round(F.sum("Total_Sales"), 2).alias("Total_Revenue_INR"),
        ).orderBy(F.desc("Units_Sold"), F.desc("Total_Revenue_INR")).limit(5).show(truncate=False)

        print("\n=== TASK 3.6: Location-Wise Revenue ===")
        sales_df.groupBy("Store_Location").agg(
            F.count("Transaction_ID").alias("Orders"),
            F.round(F.sum("Total_Sales"), 2).alias("Total_Revenue_INR"),
        ).orderBy(F.desc("Total_Revenue_INR")).show(15, truncate=False)

        print("\n=== TASK 3.7: Transactions Exceeding ₹10,000 ===")
        high_val_df = sales_df.filter(F.col("Total_Sales") > 10000.0).orderBy(F.desc("Total_Sales"))
        print(f"Transactions > ₹10,000: {high_val_df.count()}")
        high_val_df.show(10, truncate=False)

        # ====================================================================
        # TASK 4: Grouping, Aggregation, Sorting & Filtering
        # ====================================================================
        print("\n=== TASK 4: Store Location x Category Aggregation (Filtered & Sorted) ===")
        sales_df.groupBy("Store_Location", "Category").agg(
            F.count("Transaction_ID").alias("Orders"),
            F.sum("Quantity_Sold").alias("Total_Units"),
            F.round(F.sum("Total_Sales"), 2).alias("Revenue_INR"),
            F.round(F.avg("Total_Sales"), 2).alias("Avg_Order_INR"),
        ).filter(F.col("Revenue_INR") > 50000.0).orderBy(F.desc("Revenue_INR")).show(15, truncate=False)

        # ====================================================================
        # TASK 5: Compare RDDs vs. DataFrames (Live Benchmark)
        # ====================================================================
        print("\n=== TASK 5: RDD vs. DataFrame Execution Comparison ===")
        t0 = time.perf_counter()
        rdd_out = (
            sales_df.rdd.map(lambda r: (r["Category"], float(r["Quantity_Sold"]) * float(r["Unit_Price"])))
            .reduceByKey(lambda a, b: a + b)
            .map(lambda kv: (kv[0], round(kv[1], 2)))
            .collect()
        )
        rdd_ms = (time.perf_counter() - t0) * 1000.0

        t1 = time.perf_counter()
        df_out = (
            sales_df.groupBy("Category")
            .agg(F.round(F.sum(F.col("Quantity_Sold") * F.col("Unit_Price")), 2).alias("Revenue"))
            .collect()
        )
        df_ms = (time.perf_counter() - t1) * 1000.0
        print(f"  RDD API Time       : {rdd_ms:.2f} ms | {rdd_out}")
        print(f"  DataFrame API Time : {df_ms:.2f} ms | {[(r['Category'], r['Revenue']) for r in df_out]}")

        # ====================================================================
        # TASK 6: Spark UI, Execution Plan & DAG
        # ====================================================================
        print("\n=== TASK 6: Execution Plan & DAG ===")
        bi_df = (
            sales_df.filter(F.col("Total_Sales") > 10000.0)
            .groupBy("Store_Location", "Category")
            .agg(F.round(F.sum("Total_Sales"), 2).alias("High_Value_Revenue"))
            .orderBy(F.desc("High_Value_Revenue"))
        )
        bi_df.explain(mode="formatted")
        spark.sparkContext.setJobDescription("Task6_Regional_Category_BI_DAG")
        bi_df.show(10, truncate=False)
        print(f"Spark Web UI: {spark.sparkContext.uiWebUrl or 'http://localhost:4040'}")

        # ====================================================================
        # TASK 7: Lazy Evaluation & Catalyst Query Optimization
        # ====================================================================
        print("\n=== TASK 7: Lazy Evaluation & Catalyst Optimizer ===")
        t_lazy = time.perf_counter()
        opt_df = (
            raw_df.withColumn("Total_Sales", F.col("Quantity_Sold") * F.col("Unit_Price"))
            .filter(F.col("Total_Sales") > 10000.0)
            .select("Transaction_ID", "Product_Name", "Store_Location", "Total_Sales")
            .orderBy(F.desc("Total_Sales"))
        )
        print(f"Built 4 chained transformations in {(time.perf_counter() - t_lazy) * 1000:.2f} ms (lazy — no job ran yet).")
        print("Catalyst Optimized Plan (notice Column Pruning & Predicate Pushdown):")
        opt_df.explain(mode="simple")
        print(f"Action count() triggered execution -> {opt_df.count()} matching rows.")

        if keep_ui:
            input("Spark UI is live at http://localhost:4040 — press ENTER to exit...")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
