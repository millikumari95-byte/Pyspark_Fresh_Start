import os
import sys




from pyspark.sql import SparkSession
from pyspark.sql.functions import expr
# 1. FIX THE PYTHON WORKER CRASH:
# Explicitly tell PySpark to use your current Python executable for both driver and worker.
os.environ['PYSPARK_PYTHON'] = sys.executable
os.environ['PYSPARK_DRIVER_PYTHON'] = sys.executable

# ==============================================================================
# 2. SPARK SESSION INITIALIZATION
# ==============================================================================
spark = SparkSession.builder \
    .appName("Milli") \
    .master("local[*]") \
    .config("spark.driver.host", "localhost") \
    .config("spark.default.parallelism", "2") \
    .getOrCreate()


data = [
    ("00000000", "06-26-2011", 200, "Exercise", "GymnasticsPro", "cash"),
    ("00000001", "05-26-2011", 300, "Exercise", "Weightlifting", "credit"),
    ("00000002", "06-01-2011", 100, "Exercise", "GymnasticsPro", "cash"),
    ("00000003", "06-05-2011", 100, "Gymnastics", "Rings", "credit"),
    ("00000004", "12-17-2011", 300, "Team Sports", "Field", "paytm"),
    ("00000005", "02-14-2011", 200, "Gymnastics", "null", "cash")
]

# Using toDF() to create DataFrame


# ✅ Create DataFrame
df=spark.createDataFrame(data).toDF("txnno","txndate","amount","category","subcategory","spendmode")

# Show DataFrame
df.show()
print("====== withColumn dataframe ======")
# ✅ withColumn using expr
withexpr = (df.withColumn("category", expr("upper(category)"))
           .withColumn("amount", expr("amount + 1000"))
            .withColumn("subcategory", expr("concat(subcategory, '~zeyo')"))
            .withColumn("txnno", expr("cast(txnno as int)"))
            .withColumn("status", expr("CASE WHEN spendmode = 'cash' THEN 1 ELSE 0 END"))
            .withColumn("txndate", expr("split(txndate, '-')[2]")) # year part
            .withColumnRenamed("txndate","year"))


withexpr.show()
data4 = [
    (1, "raj"),
    (2, "ravi"),
    (3, "sai"),
    (5, "rani")
]
cust = spark.createDataFrame(data4, ["id", "name"])
cust.show()

data3 = [
    (1, "mouse"),
    (3, "mobile"),
    (7, "laptop")
]

prod = spark.createDataFrame(data3, ["id", "product"])
prod.show()


innerj = cust. join(prod, ["id"], "inner")
innerj.show()
















