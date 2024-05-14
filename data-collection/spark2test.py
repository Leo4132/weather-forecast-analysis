from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, explode, when, regexp_extract, to_timestamp, \
    arrays_zip, unix_timestamp, abs, window
from pyspark.sql.types import StructField, ArrayType, IntegerType, FloatType, StructType, StringType

PAST_ENTRIES = 12
FUTURE_ENTRIES = 4  # TODO: change to 7 * 24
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
        StructField("location_id", IntegerType()),
        StructField("hourly", StructType(hourly_fields))
    ])
)

# Each location becomes its own row with a location id from 0 to 9.
# target_time represents the time the forecast (and historical) data was created

# TODO: remove filter to enable all locations
parsed_df = raw_lines.select(explode(from_json("value", json_schema)).alias("parsed_json")) \
    .select("parsed_json.*") \
    .withColumn("location_id", when(col("location_id").isNull(), 0).otherwise(col("location_id"))) \
    .filter(col("location_id") == 0) \
    .withColumn("creation_time", col("hourly.time")[PAST_ENTRIES]) \
    .select("creation_time", "location_id", "hourly.*") \
    .melt(ids=["creation_time", "location_id", "time"], values=None, variableColumnName='measurement',
          valueColumnName='value') \
    .withColumn("creation_time", to_timestamp("creation_time", "yyyy-MM-dd'T'HH:mm")) \
    .withColumn("variable", regexp_extract("measurement", MODEL_PATTERN, 1)) \
    .withColumn("model", regexp_extract("measurement", VARIABLE_PATTERN, 1)) \
    .drop("measurement") \
    .withColumn("time_value", arrays_zip("time", "value")) \
    .drop("time", "value") \
    .withColumn("time_value", explode("time_value")) \
    .withColumn("target_time", to_timestamp(col("time_value.time"), "yyyy-MM-dd'T'HH:mm")) \
    .withColumn("value", col("time_value.value")) \
    .drop("time_value") \
    .withColumn("forecast_delta",
                ((unix_timestamp("target_time") - unix_timestamp('creation_time')) / 3600).cast("int"))

# query = parsed_df \
#    .writeStream \
#    .outputMode("append") \
#    .format("console") \
#    .start()

# parsed_df.printSchema()


# grouped_df = parsed_df.withWatermark().groupby("location_id", "variable", "model", "target_time")

measured_values_df = parsed_df.filter(col("forecast_delta") == 0) \
    .withWatermark("target_time", "1 hours") \
    .drop("creation_time", "forecast_delta")  # TODO: check whether past values are correct

forecasted_values_df = parsed_df.filter((col("forecast_delta") > 0) & (col("value").isNotNull())) \
    .withWatermark("creation_time", str(FUTURE_ENTRIES + 1) + " hours") \
    .withColumnRenamed("value", "predicted_value") \

joined_df = measured_values_df.join(forecasted_values_df, ["location_id", "variable", "model", "target_time"]) \
    .withColumn("error", abs(col("value") - col("predicted_value"))) \
    .drop("value", "predicted_value")

joined_df = joined_df \
    .withColumn("forecast_window",
                when(joined_df.forecast_delta <= 3, "short")
                .when((joined_df.forecast_delta > 3) & (joined_df.forecast_delta <= 72), "medium")
                .otherwise("long")) \
    .drop("forecast_delta")

grouped_df = joined_df \
    .groupBy(
    window("target_time", "1 days"),
    "location_id", "variable", "model", "forecast_window") \
    .avg("error") \
    .withColumn("window_start", col("window.start")) \
    .drop("window")

query = joined_df \
    .writeStream \
    .outputMode("append") \
    .format("console") \
    .start()

# query = grouped_df \
#     .writeStream \
#     .format("csv") \
#     .outputMode("append") \
#     .option("path", "export") \
#     .option("checkpointLocation", "export/checkpoints") \
#     .start()

grouped_df.printSchema()

query.awaitTermination()
