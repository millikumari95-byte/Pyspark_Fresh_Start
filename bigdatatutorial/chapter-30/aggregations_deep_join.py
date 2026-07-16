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


###Left Join
#
# print("=====left join=====")
# leftjoin = cust. join(prod,["id"],"left")
# leftjoin.show()
#
# print("=====left join=====")
# leftjoin = cust. join(prod,["id"],"left").orderBy("id")
# leftjoin.show()
# ###right join
# print("=====right join=====")
# rightjoin = cust. join(prod,["id"],"right").orderBy("id")
# rightjoin.show()
#
# ##FULL JOIN
# print("=====FULL  join=====")
# fulljoin = cust. join(prod,["id"],"full").orderBy("id")
# fulljoin.show()

# print("=====INNER join=====")
# joindf= cust. join(prod,cust["id"]==prod ["cid"], "inner")
# joindf.show()

# print("=====FULL  join=====")
# fulldf= cust. join(prod,cust["id"]==prod ["cid"], "full")
# fulldf.show()

# print("=====left  join=====")
# leftdf= cust. join(prod,cust["id"]==prod ["cid"], "left")
# leftdf.show()

# print("=====right  join=====")
# rightdf= cust. join(prod,cust["id"]==prod ["cid"], "right")
# rightdf.show()


# finaldf=(
#     fulldf.withColumn("id",expr("case when id is null then cid else id end"))
# )
# finaldf.show()

# finaldf=(
#     fulldf.withColumn("id",expr("coalesce(id,cid) "))   ####coalesce check the null in id if its null then it will take from cid and replace the null of id with the value of cid
# )
# finaldf.show()       ### coalesce :replace nulls

leftAnti=cust.join(prod,["id"],"leftanti")
leftAnti.show()































