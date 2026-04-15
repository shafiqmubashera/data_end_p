import os
import sys
from pyspark.sql import SparkSession


os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["HADOOP_HOME"] = "C:\\hadoop"
spark = SparkSession.builder \
    .appName("CleanOutputApp") \
    .master("local[*]") \
    .getOrCreate()
from pyspark.sql.functions import to_date,col

# Reduce logs
spark.sparkContext.setLogLevel("ERROR")


###############Actual Code 
spark = SparkSession.builder \
    .appName("MyOrderApp") \
    .master("local[*]") \
    .getOrCreate()

df = spark.read.csv(
    r"C:\Users\Adeeba\Documents\Mubashera\PS\data_end_p\data\test_orders2.csv",
    header=True,
    inferSchema=True,
    sep=","
    )

df=df.withColumn("order_date", to_date("order_date", "M/d/yyyy"))
df.show(5)
df.printSchema()
df.groupBy("category").sum("amount").show(5)



#####Filtering selct with spark


df.select("category", "amount").show(5)
df.withColumn("Amount_with_tax", col("amount") * 1.1).show(5)
df = df.filter(df["amount"] > 100)
df.show(5)



