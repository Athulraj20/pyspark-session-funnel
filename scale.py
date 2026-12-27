from funnel import funnel, SparkSession
from pyspark.sql import functions as F

spark = (SparkSession.builder.master("local[2]").appName("scale-funnel")
         .config("spark.ui.enabled","false")
         .config("spark.sql.shuffle.partitions","8").getOrCreate())
try:
    # Exactly half convert. Quarter abandon after add. Quarter pay before add.
    events = spark.range(100000).selectExpr(
        "id AS visitor",
        """posexplode(CASE WHEN id%4 < 2 THEN array('view','add','pay')
        WHEN id%4 = 2 THEN array('view','add','exit')
        ELSE array('view','pay','add') END) AS (seq,action)"""
    ).withColumn("minute", F.col("seq") * 5)
    replay = events.union(events.filter("visitor % 10 = 0"))
    assert replay.count() == 330000
    for n in (4, 9):
        totals = funnel(replay.repartition(n)).agg(
            F.sum("viewed"), F.sum("added"), F.sum("paid")).first()
        assert tuple(totals) == (100000, 100000, 50000)
        print(n, tuple(totals))
finally:
    spark.stop()
