import os
import sys




from pyspark.sql import SparkSession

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



exprdf=df.select( "txnno",
                  "txndate",
                  "amount",
                  "category",
                  "subcategory",
                  "spendmode"

                  )
exprdf.show()

##the column uppper category does not exist
exprdf=df.selectExpr( "txnno",
                  "txndate",
                  "amount",
                  "upper(category)",
                  "subcategory",
                  "spendmode"

                  )
exprdf.show()

exprdf=df.selectExpr( "txnno",
                      "txndate",
                      "amount",
                      "upper(category) as category",
                      "subcategory",
                      "spendmode"

                      )
exprdf.show()

exprdf=df.selectExpr( "txnno",
                      "txndate",
                      "amount + 1000 as amount",
                      "upper(category) as category",
                      "subcategory",
                      "spendmode"

                      )
exprdf.show()

exprdf=df.selectExpr( "txnno",
                      "txndate",
                      "amount + 1000 as amount",
                      "upper(category) as category",
                      "concat(subcategory,'~zeyo')",
                      "spendmode"

                      )
exprdf.show()

exprdf=df.selectExpr( "cast (txnno as int)as txnno",
                      "txndate",
                      "amount + 1000 as amount",
                      "upper(category) as category",
                      "concat(subcategory,'~zeyo')as subcategory ",
                      "spendmode"

                      )
exprdf.show()

exprdf=df.selectExpr( "cast (txnno as int)as txnno",
                      "split(txndate,'-')[2]as year ",
                      "amount + 1000 as amount",
                      "upper(category) as category",
                      "concat(subcategory,'~zeyo')as subcategory ",
                      "spendmode"

                      )
exprdf.show()
exprdf=df.selectExpr( "cast (txnno as int)as txnno",
                      "split(txndate,'-')[2]as year ",
                      "amount + 1000 as amount",
                      "upper(category) as category",
                      "concat(subcategory,'~zeyo')as subcategory ",
                      "spendmode",
                      "case when spendmode='cash' then 1 else 0 end as status"


                      )
exprdf.show()












