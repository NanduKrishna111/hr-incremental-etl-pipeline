from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("HR_Pipeline_Test") \
    .master("local[*]") \
    .getOrCreate()

print("PySpark started successfully!")

data = [
    (1, "Nandu", 50000),
    (2, "Rahul", 60000),
    (3, "Anu", 55000)
]

columns = ["id", "name", "salary"]

df = spark.createDataFrame(data, columns)

df.show()

spark.stop()