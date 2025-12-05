
from pyspark.sql.functions import sum as spark_sum, count, col, month
from database import tables
from pyspark.sql.types import DecimalType

tables['order_items'] = (
    tables['order_items']
    .withColumn("list_price", col("list_price").cast(DecimalType(38, 2)))
    .withColumn("discount", col("discount").cast(DecimalType(38, 2)))
)

def task_1():
    
    order_items = tables['order_items']
    products = tables['products']
    
    result = (
        order_items.alias("oi")
        .join(products.alias("p"), col("p.product_id") == col("oi.product_id"))
        .select(
            col("p.product_name"),
            (col("oi.list_price") * col("oi.discount")).alias("discounted_price"),
            col("oi.product_id")
        )
        .groupBy("product_name")
        .agg(
            spark_sum("discounted_price").alias("total_sales"),
            count("*").alias("quantity")
        )
        .orderBy(col("total_sales").desc())
    )

    result.show()
        
def task_2():
    result = (
    tables['orders']
    .groupBy("order_status")
    .agg(count("*").alias("count_status"))
    .orderBy(col("order_status"))
    )
    result.show()
    
def task_3():
    order_items = tables['order_items']
    products = tables['products']
    orders = tables['orders']
    helper1 = (
        order_items.alias('oi')
        .join(products, on='product_id')
        .select('order_id', 'oi.list_price', 'discount')
    )
    result = (
        helper1
        .join(orders, on='order_id')
        .withColumn('order_month', month('order_date'))
        .groupBy('order_month')
        .agg(spark_sum(col('list_price') * col('discount')).alias('total_sales'))
        .orderBy('order_month')
    )
    result.show()
    
def task_4():
    order_items = tables['order_items']
    orders = tables['orders']
    customers = tables['customers'].alias('c')
    CTE = (
        order_items
        .join(orders, on='order_id')
    )
    
    result = (
        customers
        .join(CTE, on='customer_id')
        .groupBy('c.customer_id', 'first_name', 'last_name')
        .agg(spark_sum(col('list_price') * (1 - col('discount'))).alias('total_spending'))
        .orderBy(col('total_spending').desc())
        .limit(5)
    )
    result.show()