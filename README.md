# DIA Exercise – Ship Collision Detection

This is our solution to the ship collision detection exercise for Data Integration and Large-scale Analysis (DIA) at TU Berlin, WiSe 2026/27. The goal is to find pairs of AIS reports from ships that come within 100 m of each other in the next five minutes. We do it with pandas first, then with PySpark, and then compare how fast each one is and how it scales.

The code is in the `src` folder. `collisionDetectionPandas.py` is the pandas version (Task 1) and `collisionDetectionSpark.py` is the Spark version (Task 2). The report is `report.pdf`, written in Typst (`report.typ`). It covers all three tasks, including the runtime comparison (Task 3).

NOTE: Only the methods we were supposed to fill in are changed. Everything else in the two scripts is the framework code from the course and has to stay exactly as it is, otherwise the whole exercise gets zero points. So please don't touch anything outside those methods, and don't add any new dependencies either.

How to run it: you need Python 3.12 and the pinned packages (`pip install -r src/requirements.txt`, or Poetry with `src/pyproject.toml`). Spark also needs Java 17 or 21; I used 21. The dataset isn't in the repo because it comes with the course material. Put `aisdk-2025-01-01-prefiltered.csv` into a `data` folder in the repo root. Then run both scripts from the repo root, pandas first, because the Spark script checks its result against the pickle the pandas script writes:

```
python src/collisionDetectionPandas.py
python src/collisionDetectionSpark.py
```

For Spark I ran with `spark.sql.session.timeZone UTC` and 16 shuffle partitions. Locally on Windows I also had to set `SPARK_LOCAL_IP=127.0.0.1`.

Whats done: all six methods are implemented (1.1 to 1.3 and 2.1 to 2.3). From the 22,740 reports in the sample, 22,160 are left after preprocessing, and pandas single-threaded, pandas multiprocessing and Spark all find the same 6,356 collision pairs. I also checked the pandas version against a brute-force run without any of the filters and it matched. The benchmarks for Task 3 (the original data plus 2x and 4x bigger copies) are in the report.

Whats left: the contribution table in the report still needs everyone's names and percentages per task. After that we zip the two scripts and the PDF as `DIA Exercise <studentID>.zip` (max 5 MB) and submit it in ISIS by 28 January 2027, 23:59.
