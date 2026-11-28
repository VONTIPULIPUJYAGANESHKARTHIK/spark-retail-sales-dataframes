# Retail sales analysis with Spark DataFrames

Vontipuli Pujya Ganesh Karthik • DL.AI.U4AID24141 • Assignment 2

## Run

From this directory, with PySpark 3.5.3 available, run the following command. The optional inspection flag keeps the application alive after the analyses finish.

```sh
spark-submit --master 'local[2]' --conf spark.sql.shuffle.partitions=4 sales.py --inspect
```

## Data and results

The original teaching CSV contains 53 fictional store transactions in INR. Four test cases demonstrate a missing location (T049), negative quantity (T050), malformed price (T051) and impossible date (T052). The validation output identifies their transaction IDs and reasons. The 49 valid rows contribute ₹1,676,800. T053 totals exactly ₹10,000 and is excluded by the strict high-value filter.

| Category | Revenue (₹) |
|---|---:|
| Accessories | 79,400 |
| Audio | 283,400 |
| Displays | 1,314,000 |

Delhi led with ₹777,950, followed by Pune at ₹451,550 and Bengaluru at ₹447,300. Monitors led by volume at 49 units. The next four were Speaker (35), Projector (22), Webcam (22) and Mouse (20). Ties use ascending product name. Profitability would require product costs. Revenue and unit volume are the measures available here.

[Full output](results/output.txt) includes both schemas, all transaction amounts, rejected records, rankings, grouped totals, the high-value subset and the execution plan.

## Execution comparison

| Aspect | RDD implementation | DataFrame implementation |
|---|---|---|
| Representation | Python tuples of category and decimal amount | Named columns with Spark SQL types |
| Aggregation | map builds pairs and reduceByKey adds values per key | groupBy and sum express the desired result |
| Planning | Spark schedules the partition dependencies. Python processes the map and reduce functions. | Catalyst analyzes the column expressions and plans projection, partial aggregation, shuffle and final aggregation. |
| Evidence | The program collects sorted key/value totals. | An assertion compares every category total with the RDD result. |

Building the category query submitted zero jobs. Collect triggered five jobs in this run with adaptive execution enabled. Earlier actions performed schema loading and data-quality reporting. The category plan shows the exchange needed to bring matching keys together, then a final aggregation. Sorting the output can require a separate exchange. Adaptive execution can coalesce small shuffle partitions once Spark knows their sizes. The comparison establishes result equivalence on the same cleaned input.

Open the running application's printed Spark UI URL. The Jobs tab lists the category job group. Open a job and expand DAG Visualization to inspect its stage dependencies. Under SQL / DataFrame, open the corresponding collect execution to inspect its physical operators.

Captured from the local Spark application: [Jobs overview](results/jobs.png), [category job DAG](results/category-dag.png), and [SQL execution plan](results/query-plan.png).
