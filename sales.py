import argparse
from operator import add
from pyspark.sql import SparkSession, Window, functions as F

parser = argparse.ArgumentParser()
parser.add_argument("--input", default="data/sales.csv")
parser.add_argument("--inspect", action="store_true", help="Keep the Spark UI open until Enter")
args = parser.parse_args()
spark = SparkSession.builder.appName("Retail sales analysis").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
try:
    raw = spark.read.option("header", True).csv(args.input)
    print("Input schema")
    raw.printSchema()
    df = raw.select(*(F.trim(F.col(c)).alias(c) for c in raw.columns))
    df = (df.withColumn("quantity", F.expr("try_cast(quantity as int)"))
          .withColumn("unit_price", F.expr("try_cast(unit_price as decimal(12,2))"))
          .withColumn("transaction_date", F.expr("try_cast(transaction_date as date)"))
          .withColumn("id_count", F.count("*").over(Window.partitionBy("transaction_id"))))
    print("Typed schema")
    df.drop("id_count").printSchema()
    issues = [F.when(F.col(c).isNull() | (F.col(c) == ""), F.lit("missing " + c))
              for c in ["transaction_id", "product", "category", "location"]]
    for c in ["quantity", "unit_price"]:
        issues.append(F.when(F.col(c).isNull() | (F.col(c) <= 0), F.lit("invalid " + c)))
    issues.extend([F.when(F.col("transaction_date").isNull(), "invalid date"),
                   F.when(F.col("id_count") > 1, "duplicate transaction ID")])
    checked = df.withColumn("issues", F.concat_ws(", ", *issues)).drop("id_count")
    print("Rejected transactions")
    checked.filter("issues <> ''").orderBy("transaction_id").show(100, False)
    valid = (checked.filter("issues = ''").drop("issues")
             .withColumn("amount", F.col("quantity") * F.col("unit_price")))
    print("Valid transactions and amounts (INR)")
    valid.orderBy("transaction_id").show(100, False)
    sc = spark.sparkContext
    sc.setJobGroup("category", "Category revenue aggregation")
    jobs = lambda: len(sc.statusTracker().getJobIdsForGroup("category"))
    baseline = jobs()
    revenue = valid.groupBy("category").agg(F.sum("amount").alias("revenue")).orderBy("category")
    print("New jobs after defining category query:", jobs() - baseline)
    revenue.explain("extended")
    category_rows = revenue.collect()
    print("Category revenue (INR)", category_rows)
    print("New jobs after collect:", jobs() - baseline)
    sc.setJobGroup("other", "Product and location analyses")
    print("Top five products by units")
    (valid.groupBy("product").agg(F.sum("quantity").alias("units"))
     .orderBy(F.desc("units"), "product").limit(5).show())
    print("Revenue by location (INR)")
    valid.groupBy("location").agg(F.sum("amount").alias("revenue")).orderBy("location").show()
    print("Sales above INR 10000")
    valid.filter("amount > 10000").orderBy("transaction_id").show(100, False)
    print("Equivalent RDD category aggregation")
    pairs = valid.select("category", "amount").rdd.map(lambda row: (row.category, row.amount))
    totals = sorted(pairs.reduceByKey(add).collect())
    print(totals)
    assert totals == [(r.category, r.revenue) for r in category_rows]
    if args.inspect:
        input("Open the Spark UI at " + str(sc.uiWebUrl) + ". Press Enter to finish.\n")
finally:
    spark.stop()
