from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, DecimalType, IntegerType, LongType
from config import settings

spark = (
    SparkSession.builder
    .appName('Myapp')
    .config("spark.jars", "/home/ssgagent2klassaa/postgresql-42.7.3.jar")
    .getOrCreate()
)

tables = {}


for dbtable in ['brands', 'categories', 
                'customers', 'order_items', 
                'orders', 'products', 'staffs', 
                'stocks', 'stores']:
    
    tables[dbtable] = (
        spark.read.format('jdbc')
        .option('url', settings.url)
        .option('dbtable', dbtable)
        .option('user', settings.DB_USER)
        .option('password', settings.DB_PASS)
        .option("driver", "org.postgresql.Driver")
        .load()
    )

