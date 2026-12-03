
import sys
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.context import SparkContext
from pyspark.sql.functions import col

args = getResolvedOptions(sys.argv, ["JOB_NAME"])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args["JOB_NAME"], args)

def read_table(name):
    return glueContext.create_dynamic_frame.from_catalog(
        database="stedi",
        table_name=name
    ).toDF()

steps = read_table("step_trainer_trusted")
accelerometer = read_table("accelerometer_trusted")

result = steps.alias("s").join(
    accelerometer.alias("a"),
    col("s.sensorreadingtime") == col("a.timestamp"),
    "inner"
).select(
    col("s.sensorreadingtime").alias("sensorreadingtime"),
    col("s.serialnumber").alias("serialnumber"),
    col("s.distancefromobject").alias("distancefromobject"),
    col("a.timestamp").alias("timestamp"),
    col("a.user").alias("user"),
    col("a.x").alias("x"),
    col("a.y").alias("y"),
    col("a.z").alias("z")
)

result.write.mode("overwrite").parquet(
    "s3://stedi-human-balance-2026-lab/machine_learning_curated/"
)

job.commit()
