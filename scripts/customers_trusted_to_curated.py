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

# Read trusted customers
customers = glueContext.create_dynamic_frame.from_catalog(
    database="stedi",
    table_name="customer_trusted"
).toDF()

# Read trusted accelerometer data
accelerometer = glueContext.create_dynamic_frame.from_catalog(
    database="stedi",
    table_name="accelerometer_trusted"
).toDF()

# Keep customers who have accelerometer readings
curated = customers.alias("c").join(
    accelerometer.select("user").distinct().alias("a"),
    col("c.email") == col("a.user"),
    "left_semi"
)

# Write curated customers
curated.write.mode("overwrite").parquet(
    "s3://stedi-human-balance-2026-lab/customers_curated/"
)

job.commit()
