# DIA Exercise - Ship Collision Detection

This is our solution to the ship collision detection exercise for Data Integration and Large-scale Analysis (DIA) at TU Berlin, WiSe 2026/27. We look for pairs of ships whose AIS reports show that they come within 100 m of each other in the next five minutes. We do it with pandas first, then with PySpark, and then compare how fast each one is and how well it scales.

The main files are inside the folder "src". `collisionDetectionPandas.py` is the pandas version (Task 1) and `collisionDetectionSpark.py` is the Spark version (Task 2). The report is `report.pdf`, and `report.typ` is its Typst source. The report covers all three tasks, including the runtime comparison (Task 3).

NOTE: We only changed the methods we were supposed to fill in. Everything else in the two scripts is the framework code from the course and has to stay exactly as it is, otherwise the exercise gets zero points. So please don't touch anything outside those methods, and don't add new dependencies either.

How to run it: you need Python 3.12 and the pinned packages (`pip install -r src/requirements.txt`). Spark also needs Java 17 or 21. The dataset isn't in the repo, so put `aisdk-2025-01-01-prefiltered.csv` into a `data` folder in the repo root. Then run pandas first and Spark second from the repo root, because the Spark script checks its result against the file the pandas script writes:

```
python src/collisionDetectionPandas.py
python src/collisionDetectionSpark.py
```

Whats done: all six methods are implemented (1.1 to 1.3 and 2.1 to 2.3). Pandas single-threaded, pandas multiprocessing and Spark all find the same 6,356 collision pairs in the sample data. The runtime and scalability results are in the report.

Whats left: the contribution table in the report still needs everyone's names and percentages. After that we zip the two scripts and the PDF as `DIA Exercise <studentID>.zip` and submit it in ISIS by 28 January 2027, 23:59.
