import sys
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F


def funnel(events):
    timeline = Window.partitionBy("visitor").orderBy("minute", "seq")
    gap = F.col("minute") - F.lag("minute").over(timeline)
    start = F.when(gap.isNull() | (gap > 30), 1).otherwise(0)
    rows = (events.distinct().withColumn("start", start)
            .withColumn("session", F.sum("start").over(
                timeline.rowsBetween(Window.unboundedPreceding, 0))))
    previous = (Window.partitionBy("visitor", "session").orderBy("minute", "seq")
                .rowsBetween(Window.unboundedPreceding, -1))

    def seen(flag):
        return F.coalesce(F.max(flag).over(previous), F.lit(0)) == 1

    action = F.col("action")
    return (rows.withColumn("viewed", (action == "view").cast("int"))
            .withColumn("added", ((action == "add") & seen("viewed")).cast("int"))
            .withColumn("paid", ((action == "pay") & seen("added")).cast("int"))
            .groupBy("visitor", "session")
            .agg(*(F.max(c).alias(c) for c in ["viewed", "added", "paid"]))
            .orderBy("visitor", "session"))


if __name__ == "__main__":
    spark = (SparkSession.builder.master("local[2]").appName("ordered-funnel")
             .config("spark.ui.enabled", "false")
             .config("spark.sql.shuffle.partitions", "2").getOrCreate())
    try:
        events = spark.sql("""
            SELECT * FROM VALUES
            ('A',3,2,'pay'), ('A',1,0,'view'), ('A',2,2,'add'),
            ('A',4,33,'view'), ('B',1,0,'view'), ('B',2,1,'pay'),
            ('B',3,2,'add'), ('C',1,0,'view'), ('C',2,30,'add'),
            ('C',3,31,'pay') AS e(visitor,seq,minute,action)
        """)
        expected = [('A',1,1,1,1), ('A',2,1,0,0),
                    ('B',1,1,1,0), ('C',1,1,1,1)]
        for frame in [events, events.union(events).repartition(3)]:
            output = funnel(frame)
            if "--plan" in sys.argv:
                output.explain()
            assert [tuple(r) for r in output.collect()] == expected
        print("PASS: 4 sessions, 2 ordered conversions, replay invariant")
    finally:
        spark.stop()
