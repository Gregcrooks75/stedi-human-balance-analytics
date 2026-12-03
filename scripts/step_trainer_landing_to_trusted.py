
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

customers = read_table("customers_curated")
steps = read_table("step_trainer_landing")

result = steps.alias("s").join(
    customers.select("serialnumber").distinct().alias("c"),
    col("s.serialnumber") == col("c.serialnumber"),
    "left_semi"
)

from awsglue.dynamicframe import DynamicFrame

output_frame = DynamicFrame.fromDF(
    result,
    glueContext,
    "step_trainer_trusted_output"
)

sink = glueContext.getSink(
    path="s3://stedi-human-balance-2026-lab/step_trainer_trusted/",
    connection_type="s3",
    updateBehavior="UPDATE_IN_DATABASE",
    partitionKeys=[],
    enableUpdateCatalog=True
)

sink.setCatalogInfo(
    catalogDatabase="stedi",
    catalogTableName="step_trainer_trusted"
)

sink.setFormat("glueparquet", compression="snappy")
sink.writeFrame(output_frame)

job.commit()
