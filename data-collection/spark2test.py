from itertools import chain

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, explode, when, regexp_extract, to_timestamp, \
    arrays_zip, unix_timestamp, abs, window, expr, create_map, lit
from pyspark.sql.types import StructField, ArrayType, IntegerType, FloatType, StructType, StringType

PAST_ENTRIES = 12
FUTURE_ENTRIES = 7 * 24
MODELS = ("ecmwf_aifs025", "bom_access_global", "gfs_seamless", "icon_seamless")
VARIABLES = ("surface_pressure", "cloud_cover", "relative_humidity_2m", "temperature_2m")
LOCATIONS = {0: "Locarno", 1: "Davos", 2: "Sion", 3: "Zermatt", 4: "Altdorf", 5: "Dufourspitze", 6: "Basel", 7: "Zürich", 8: "Bern", 9: "Genf"}

MAX_ERRORS = {
    "surface_pressure": 5,
    "cloud_cover": 40,
    "relative_humidity_2m": 16,
    "temperature_2m": 3
}

VARIABLE_PATTERN = "(?:" + "|".join(VARIABLES) + ")_(.+)$"
MODEL_PATTERN = "^(.+?)_(?:" + "|".join(MODELS) + ")"

spark = SparkSession \
    .builder \
    .appName("WeatherForecastAnalysis") \
    .config("spark.sql.shuffle.partitions", 1) \
    .config("spark.executor.memory", "12g") \
    .config("spark.driver.memory", "8g") \
    .config('spark.driver.extraJavaOptions', '-Duser.timezone=GMT') \
    .config('spark.executor.extraJavaOptions', '-Duser.timezone=GMT') \
    .config('spark.sql.session.timeZone', 'UTC') \
    .config("spark.jars", "lib/postgresql-42.7.3.jar") \
    .master("local[*]") \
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
parsed_df = raw_lines.select(explode(from_json("value", json_schema)).alias("parsed_json")) \
    .select("parsed_json.*") \
    .withColumn("location_id", when(col("location_id").isNull(), 0).otherwise(col("location_id"))) \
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

# TODO: check whether past values are correct
measured_values_df = parsed_df.filter(col("forecast_delta") == 0) \
    .drop("creation_time", "forecast_delta") \
    .withWatermark("target_time", "1 hours")

forecasted_values_df = parsed_df.filter((col("forecast_delta") > 0) & (col("value").isNotNull())) \
    .withColumnRenamed("value", "predicted_value") \
    .withColumnRenamed("creation_time", "f_creation_time") \
    .withColumnRenamed("location_id", "f_location_id") \
    .withColumnRenamed("variable", "f_variable") \
    .withColumnRenamed("model", "f_model") \
    .withColumnRenamed("target_time", "f_target_time") \
    .withColumnRenamed("forecast_delta", "f_forecast_delta") \
    .withWatermark("f_creation_time", "1 hours")

joined_df = measured_values_df.join(forecasted_values_df,
                                    expr(f"""
                                    location_id = f_location_id AND 
                                    variable = f_variable AND
                                    model = f_model AND
                                    target_time = f_target_time AND
                                    target_time <= f_creation_time + interval {FUTURE_ENTRIES} hours
                                    """)
                                    ) \
    .withColumn("error", abs(col("value") - col("predicted_value"))) \
    .drop("f_variable", "f_model", "f_target_time")  # "value", "predicted_value"

joined_df = joined_df \
    .withColumn("forecast_length",
                when(joined_df.f_forecast_delta <= 24, "short")
                .when((joined_df.f_forecast_delta > 24) & (joined_df.f_forecast_delta <= 72), "medium")
                .otherwise("long")) \
    .drop("f_forecast_delta")

mapping_expr = create_map([lit(x) for x in chain(*LOCATIONS.items())])
grouped_df = joined_df \
    .groupBy(window("target_time", "24 hours"), "location_id", "variable", "model", "forecast_length") \
    .avg("error", "value", "predicted_value") \
    .withColumnRenamed("avg(error)", "error") \
    .withColumnRenamed("avg(value)", "value") \
    .withColumnRenamed("avg(predicted_value)", "predicted_value") \
    .withColumn("start_time", col("window.start")) \
    .withColumn("location", mapping_expr[col("location_id")]) \
    .drop("window", "location_id") \
    .withColumn("scaled_error",
                when(col("variable") == "surface_pressure", col("error") * (100 / MAX_ERRORS["surface_pressure"]))
                .when(col("variable") == "cloud_cover", col("error") * (100 / MAX_ERRORS["cloud_cover"]))
                .when(col("variable") == "relative_humidity_2m", col("error") * (100 / MAX_ERRORS["relative_humidity_2m"]))
                .when(col("variable") == "temperature_2m", col("error") * (100 / MAX_ERRORS["temperature_2m"]))
                .otherwise(col("error"))) \
    .withColumn("scaled_error",  when(col("scaled_error") > 100, 100).otherwise(col("scaled_error")))


def foreach_batch_function(df, epoch_id):
    props = {
        "driver": "org.postgresql.Driver",
        "user": "workshop",
        "password": "dis_workshop"
    }
    if epoch_id == 0:
        df.write.jdbc(url="jdbc:postgresql://localhost:5432/workshop",
                      table="processed_data",
                      mode="overwrite",
                      properties=props)
    else:
        df.write.jdbc(url="jdbc:postgresql://localhost:5432/workshop",
                      table="processed_data",
                      mode="append",
                      properties=props)


query = grouped_df.writeStream.foreachBatch(foreach_batch_function).start()

# query = grouped_df \
#     .writeStream \
#     .outputMode("append") \
#     .format("console") \
#     .option("numRows", 1000) \
#     .start()

# For monitoring, open: http://localhost:4040/StreamingQuery/

grouped_df.printSchema()

query.awaitTermination()
