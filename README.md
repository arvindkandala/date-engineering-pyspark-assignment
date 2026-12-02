# PySpark Wine Quality Pipeline

## Summary
Built a distributed data processing and analytics workflow in Databricks using PySpark, Spark SQL, and Delta tables. The project scales red and white wine quality datasets to approximately 1 GB through controlled duplication and examines Spark execution and optimization behavior.

## Data and methodology
The source CSVs are Databricks sample datasets under `/databricks-datasets/wine-quality/`. The notebook reads both datasets, adds a wine-type column, combines them, and expands the data using a cross join with a range DataFrame.

The pipeline filters invalid or missing values, derives a high-quality indicator (quality ≥ 7) and an alcohol-to-residual-sugar ratio, and computes grouped statistics by wine type and quality. It joins pre-aggregated red and white wine statistics and runs additional Spark SQL queries against a temporary view.

## Outputs
The workflow writes managed Delta tables:
- `student_db.wine_quality_summary`
- `student_db.wine_quality_compare`

## Performance analysis
The original experiment examined physical execution plans, column pruning, early filtering, partial aggregation, shuffle stages, and join behavior. Manual repartitioning reportedly increased runtime in this workload, so default partitioning was retained.

## Findings and limitations
The analysis compares quality distributions and relationships between alcohol content, residual sugar, and wine quality. Replication increases processing volume but does not introduce independent observations or new statistical information.

## Repository structure and reproduction
- `Data Engineering Assignment.ipynb`: complete notebook
- `ScreenshotsForGrading/`: execution evidence

Import the notebook into a Databricks workspace with access to the sample datasets and permission to create the destination tables.

## Technologies
PySpark, Spark SQL, Databricks, Delta Lake, distributed data processing.
