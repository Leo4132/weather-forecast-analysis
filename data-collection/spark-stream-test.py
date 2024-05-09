from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, explode, schema_of_json, when, regexp_extract
from pyspark.sql.types import StructField, ArrayType, IntegerType, FloatType, StructType, StringType

PAST_ENTRIES = 12
FUTURE_ENTRIES = 24 * 7
MODELS = ("ecmwf_aifs025", "bom_access_global", "gfs_seamless", "icon_seamless")
VARIABLES = ("surface_pressure", "cloud_cover", "relative_humidity_2m", "temperature_2m")

VARIABLE_PATTERN = "(?:" + "|".join(VARIABLES) + ")_(.+)$"
MODEL_PATTERN = "^(.+?)_(?:" + "|".join(MODELS) + ")"

spark = SparkSession \
    .builder \
    .appName("StructuredNetworkWordCount") \
    .getOrCreate()

raw_lines = spark \
    .readStream \
    .format("socket") \
    .option("host", "localhost") \
    .option("port", 12345) \
    .load()


hourly_fields = [StructField("time", ArrayType(StringType()))]
hourly_units_fields = [StructField("time", StringType())]
for model in MODELS:
    for variable in VARIABLES:
        name = f"{variable}_{model}"
        hourly_fields.append(StructField(name, ArrayType(FloatType())))
        hourly_units_fields.append(StructField(name, StringType()))
json_schema = ArrayType(
    StructType([
        # StructField("latitude", FloatType()),
        # StructField("longitude", FloatType()),
        # StructField("generationtime_ms", FloatType()),
        # StructField("utc_offset_seconds", IntegerType()),
        # StructField("timezone", StringType()),
        #  StructField("timezone_abbreviation", StringType()),
        # StructField("elevation", FloatType()),
        StructField("location_id", IntegerType()),
        #StructField("hourly_units", StructType(hourly_units_fields)),
        StructField("hourly", StructType(hourly_fields))
    ])
)

# Each location becomes its own row with a location id from 0 to 9.
# target_time represents the time the forecast (and historical) data was created
parsed_df = raw_lines.select(explode(from_json("value", json_schema)).alias("parsed_json")) \
    .select("parsed_json.*") \
    .withColumn("location_id", when(col("location_id").isNull(), 0).otherwise(col("location_id"))) \
    .withColumn("target_time", col("hourly.time")[PAST_ENTRIES]) \
    .select("target_time", "location_id", "hourly.*") \
    .melt(ids=["target_time", "location_id", "time"], values=None, variableColumnName='measurement', valueColumnName='value') \
    .withColumn("variable", regexp_extract("measurement", MODEL_PATTERN, 1)) \
    .withColumn("model", regexp_extract("measurement", VARIABLE_PATTERN, 1)) \
    .drop("measurement")

query = parsed_df \
    .writeStream \
    .outputMode("append") \
    .format("console") \
    .start()

query.awaitTermination()
