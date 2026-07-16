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


antijoin=cust.join(prod,["id"],"leftanti")
antijoin.show()

# - Keeps rows from 'prod' (right side) where 'id' does not exist in 'cust' (left side).
rightAnti = prod.join(cust, ["id"], "leftanti")

# Show the result
rightAnti.show()

#CROSS join
crossjoin=cust.crossJoin(prod)
crossjoin.show()





