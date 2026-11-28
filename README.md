# Assignment 2: Sales Data Processing and Business Intelligence Using Spark DataFrames

Clean, flat **PySpark DataFrame** project solving Tasks 1–7 strictly in order.

## Dataset
- **Recommended Kaggle Dataset:** https://www.kaggle.com/datasets/vivek468/superstore-dataset-final (`Sample - Superstore.csv`, 2.29 MB)
- **Bundled Ready-to-Run Dataset:** `retail_sales_transactions.csv` (120 INR transactions including 5 intentional missing/invalid rows for Task 3.2)
- Drop `Sample - Superstore.csv` in this folder to run on the Kaggle dataset automatically, or run as-is using `retail_sales_transactions.csv`.

## Files (Flat Structure)
- `sales_dataframe_bi.py` — Complete PySpark DataFrame code sorted sequentially from Task 1 to Task 7
- `requirements.txt` — `pyspark>=3.5.0`
- `retail_sales_transactions.csv` — Retail sales CSV dataset

## How to Run
```bash
pip install -r requirements.txt
python sales_dataframe_bi.py            # Run Tasks 1-7
python sales_dataframe_bi.py --keep-ui  # Keep Spark UI open at http://localhost:4040 for DAG screenshots
```

## Task 5: RDD vs. DataFrame Comparison
| Dimension | RDD | DataFrame |
| :--- | :--- | :--- |
| Data Representation | Unstructured objects (no schema) | Structured table with named columns & schema |
| Optimization | None | Catalyst Optimizer (predicate pushdown, column pruning) |
| Execution Engine | Standard JVM/Python serialization | Tungsten off-heap memory + Whole-Stage CodeGen |
| API Style | Procedural (`map`, `reduceByKey`) | Declarative (`select`, `filter`, `groupBy`, `agg`) |
