"""Catalog observations and model evaluation, shared by Spark and Databricks."""

from pyspark.sql import functions as F
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import LinearRegression
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.evaluation import RegressionEvaluator, MulticlassClassificationEvaluator


def catalog(spark, path):
    raw = spark.read.option("header", True).option("mode", "FAILFAST").csv(path)
    bronze = raw.toDF(*(c.strip().replace(" ", "_") for c in raw.columns))
    typed = bronze
    for col, dtype in {
        "Price": "decimal(12,2)",
        "Stock_Level": "int",
        "Discount": "double",
        "Tax_Rate": "double",
        "Popularity_Index": "int",
    }.items():
        typed = typed.withColumn(col, F.expr(f"try_cast({col} as {dtype})"))
    valid = F.coalesce(
        (F.length(F.trim("Product_ID")) > 0)
        & (F.length(F.trim("Category")) > 0)
        & (F.col("Price") > 0)
        & (F.col("Stock_Level") >= 0)
        & F.col("Discount").between(0, 100)
        & F.col("Tax_Rate").between(0, 100)
        & F.col("Popularity_Index").between(0, 100),
        F.lit(False),
    )
    silver = typed.where(valid).cache()
    rejects = typed.where(~valid)
    gold = (
        silver.groupBy("Category")
        .agg(
            F.count("*").alias("observations"),
            F.countDistinct("Product_ID").alias("distinct_ids"),
            F.round(F.avg("Price"), 2).alias("mean_list_price"),
            F.sum((F.col("Stock_Level") == 0).cast("long")).alias("zero_stock_rows"),
            F.round(F.avg((F.col("Stock_Level") == 0).cast("double")) * 100, 3).alias(
                "zero_stock_pct"
            ),
        )
        .orderBy("Category")
    )
    return bronze, silver, rejects, gold


def evaluate(silver):
    # Repeated identifiers always land in the same fold.
    rows = silver.withColumn(
        "fold", F.pmod(F.xxhash64("Product_ID"), F.lit(5))
    ).withColumn("popular", (F.col("Popularity_Index") >= 50).cast("double"))
    features = VectorAssembler(
        inputCols=["Price", "Discount", "Tax_Rate"], outputCol="features"
    )
    data = features.transform(rows).select(
        "Product_ID", "fold", "features", "Stock_Level", "popular"
    )
    train, test = data.where("fold != 0").cache(), data.where("fold = 0").cache()
    assert not train.join(test, "Product_ID").take(1), "Product overlap"
    mean, freq = train.agg(F.avg("Stock_Level"), F.avg("popular")).first()
    rmse = RegressionEvaluator(labelCol="Stock_Level", metricName="rmse")
    acc = MulticlassClassificationEvaluator(labelCol="popular", metricName="accuracy")
    lr = LinearRegression(labelCol="Stock_Level", regParam=0.01).fit(train)
    classifier = LogisticRegression(labelCol="popular", maxIter=15, regParam=0.01).fit(
        train
    )
    metrics = dict(
        train_rows=train.count(),
        test_rows=test.count(),
        mean_rmse=rmse.evaluate(test.withColumn("prediction", F.lit(mean))),
        model_rmse=rmse.evaluate(lr.transform(test)),
        majority_accuracy=acc.evaluate(
            test.withColumn("prediction", F.lit(float(freq >= 0.5)))
        ),
        model_accuracy=acc.evaluate(classifier.transform(test)),
    )
    train.unpersist()
    test.unpersist()
    return metrics


def locations(silver):
    # Location groups describe the sample, not individual customer behavior.
    from pyspark.ml.clustering import KMeans
    from pyspark.ml.feature import StandardScaler

    places = silver.groupBy("Customer_Location").agg(
        F.avg("Price").alias("avg_price"),
        F.avg("Stock_Level").alias("avg_stock"),
        F.avg("Popularity_Index").alias("avg_popularity"),
    )
    vectors = VectorAssembler(
        inputCols=["avg_price", "avg_stock", "avg_popularity"], outputCol="raw"
    ).transform(places)
    scaler = StandardScaler(inputCol="raw", outputCol="features", withMean=True).fit(
        vectors
    )
    scaled = scaler.transform(vectors)
    return KMeans(k=3, seed=42).fit(scaled).transform(scaled).drop("raw", "features")


if __name__ == "__main__":
    import json
    import sys
    from pyspark.sql import SparkSession

    spark = (
        SparkSession.builder.master("local[2]")
        .appName("Catalog")
        .config("spark.sql.shuffle.partitions", 4)
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    try:
        raw, valid, bad, report = catalog(spark, "ecommerce_dataset.csv")
        report.show(truncate=False)
        assert raw.count() == valid.count() + bad.count() == 99999
        assert valid.select("Product_ID").distinct().count() == 9000
        assert bad.count() == 0 and report.count() == 5
        assert report.agg(F.sum("zero_stock_rows")).first()[0] == 199
        assert report.agg(F.sum("observations")).first()[0] == valid.count()
        if "--models" in sys.argv:
            print(json.dumps(evaluate(valid), indent=2))
            assert locations(valid).count() == 15
        print("Catalog checks passed")
    finally:
        spark.stop()
