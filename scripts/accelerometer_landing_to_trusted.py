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

# Read accelerometer data from Glue Data Catalog
accelerometer = glueContext.create_dynamic_frame.from_catalog(
    database="stedi",
    table_name="accelerometer_landing"
).toDF()

# Read trusted customers from Glue Data Catalog
customers = glueContext.create_dynamic_frame.from_catalog(
    database="stedi",
    table_name="customer_trusted"
).toDF()

# Keep accelerometer readings from consenting customers
trusted = accelerometer.alias("a").join(
    customers.select("email").distinct().alias("c"),
    col("a.user") == col("c.email"),
    "left_semi"
)

# Write trusted accelerometer records
trusted.write.mode("overwrite").parquet(
    "s3://stedi-human-balance-2026-lab/accelerometer_trusted/"
)

job.commit()
