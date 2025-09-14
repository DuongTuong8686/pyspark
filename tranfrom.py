

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, last
from pyspark.sql.window import Window
spark = SparkSession.builder \
    .appName("ETL BanHang") \
    .master("local[*]") \
    .config("spark.jars", "mysql-connector-j-9.1.0.jar") \
    .config("spark.local.dir", "C:\\spark\\temp") \
    .getOrCreate()
df = spark.read.csv("dulieubanhang100.csv", header=True, inferSchema=True)
df = df.dropDuplicates(["id_mua_hang"])
df = df.withColumn("gmail", when(col("gmail").isNull(), "unknown@gmail.com").otherwise(col("gmail")))
df = df.withColumn("sdt", col("sdt").cast("int"))
window_spec = Window.orderBy("id_mua_hang").rowsBetween(Window.unboundedPreceding, 0)
df = df.withColumn("ngay_mua",
                   when(col("ngay_mua").isNull(), last("ngay_mua", ignorenulls=True).over(window_spec))
                   .otherwise(col("ngay_mua")))
df.write.format("jdbc") \
    .option("url", "jdbc:mysql://localhost:3306/sparketl_db") \
    .option("driver", "com.mysql.cj.jdbc.Driver") \
    .option("dbtable", "ban_hang") \
    .option("user", "root") \
    .option("password", "Tuongdk123.") \
    .mode("overwrite") \
    .save()
spark.stop()
