from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("lab-rdd").master("local[*]").getOrCreate()
sc = spark.sparkContext
sc.setLogLevel("ERROR")

users_lines = sc.textFile("users.csv")
orders_lines = sc.textFile("orders.csv")

print("Nombre de partitions par defaut pour users :", users_lines.getNumPartitions())
print("Nombre de partitions par defaut pour orders :", orders_lines.getNumPartitions())

orders_repartitioned = orders_lines.repartition(8)
print("Nombre de partitions apres repartition(8) :", orders_repartitioned.getNumPartitions())

header = orders_lines.first()
orders_data = orders_lines.filter(lambda line: line != header and line.strip() != "")
print("Nombre total de lignes dans orders_data :", orders_data.count())

def parse_order(line):
    order_id, user_id, date, quantity, product = line.split(",")
    return {
        "order_id": order_id,
        "user_id": user_id,
        "date": date,
        "quantity": int(quantity),
        "product": product.strip().lower(),
    }

orders_rdd = orders_data.map(parse_order).cache()
print("3 premieres commandes parsees :")
for o in orders_rdd.take(3):
    print(o)

from operator import add

user_quantity_reduce = orders_rdd.map(lambda o: (o["user_id"], o["quantity"])).reduceByKey(add)
print("Top 3 par reduceByKey :")
print(user_quantity_reduce.take(3))

user_quantity_grouped = (
    orders_rdd
    .map(lambda o: (o["user_id"], o["quantity"]))
    .groupByKey()
    .mapValues(sum)
)
print("Top 3 par groupByKey :")
print(user_quantity_grouped.take(3))

spark.stop()
