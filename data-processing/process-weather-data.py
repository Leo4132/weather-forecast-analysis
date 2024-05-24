from itertools import chain

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, explode, when, regexp_extract, to_timestamp, \
    arrays_zip, unix_timestamp, abs, window, expr, create_map, lit
from pyspark.sql.types import StructField, ArrayType, IntegerType, FloatType, StructType, StringType


# This script performs the actual data processing. To start it you can use 'run-weather-forecast-analysis.sh'.
# Make sure that the Database address and password is set and the JDBC driver is located in your home directory.

DB_IP = "172.31.49.1"  # Result Database address
PAST_ENTRIES = 12
FUTURE_ENTRIES = 7 * 24
MODELS = ("ecmwf_aifs025", "bom_access_global", "gfs_seamless", "icon_seamless")
VARIABLES = ("surface_pressure", "cloud_cover", "relative_humidity_2m", "temperature_2m")
LOCATIONS = {0: "Locarno", 1: "Davos", 2: "Sion", 3: "Zermatt", 4: "Altdorf", 5: "Dufourspitze", 6: "Basel",
             7: "Zürich", 8: "Bern", 9: "Genf"}

# We use the 97-th percentile of the errors averaged over a day to make the different variables comparable
RESCALE_ERRORS = {
    "surface_pressure": 3.9,
    "cloud_cover": 46.7,
    "relative_humidity_2m": 13.9,
    "temperature_2m": 2.7
}

VARIABLE_PATTERN = "(?:" + "|".join(VARIABLES) + ")_(.+)$"
MODEL_PATTERN = "^(.+?)_(?:" + "|".join(MODELS) + ")"

spark = SparkSession \
    .builder \
    .appName("WeatherForecastAnalysis") \
    .config("spark.sql.shuffle.partitions", 10) \
    .config("spark.executor.memory", "4g") \
    .config("spark.driver.memory", "3g") \
    .config('spark.driver.extraJavaOptions', '-Duser.timezone=GMT') \
    .config('spark.executor.extraJavaOptions', '-Duser.timezone=GMT') \
    .config('spark.sql.session.timeZone', 'UTC') \
    .master("yarn") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# Defining a TCP socket input source (alternatively, a file source could be used if the processing should run continuously)
raw_lines = spark \
    .readStream \
    .format("socket") \
    .option("host", "localhost") \
    .option("port", 12345) \
    .load()

# Define the JSON schema of the API responses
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

# Each combination of location, creation_time, target_time, model and variable becomes its own row.
# creation_time represents the time the forecast (and historical) data was created
# target_time represents the time for which the forecast predicts (and historical data measures) a variable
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

# split up parsed_df into measured and forecasted values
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

# join forecasts with actual measured values and compute the error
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

# forecast_delta has a resolution of 1 hour, which is too fine for further analysis.
# We instead introduce "forecast_length" (short / medium / long)
joined_df = joined_df \
    .withColumn("forecast_length",
                when(joined_df.f_forecast_delta <= 24, "short")
                .when((joined_df.f_forecast_delta > 24) & (joined_df.f_forecast_delta <= 72), "medium")
                .otherwise("long")) \
    .drop("f_forecast_delta")

# Perform a windowed grouped aggregation
# - tumbling window of width 24 hours
# - grouping columns are "location_id", "variable", "model" and "forecast_length"
# The error is aggregated by calculating the average in each group.
# Additionally, a scaled error is computed that makes the different variables comparable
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
                when(col("variable") == "surface_pressure", col("error") * (100 / RESCALE_ERRORS["surface_pressure"]))
                .when(col("variable") == "cloud_cover", col("error") * (100 / RESCALE_ERRORS["cloud_cover"]))
                .when(col("variable") == "relative_humidity_2m", col("error") * (100 / RESCALE_ERRORS["relative_humidity_2m"]))
                .when(col("variable") == "temperature_2m", col("error") * (100 / RESCALE_ERRORS["temperature_2m"]))
                .otherwise(col("error")))


# Write row to persistent storage (Postgres DB)
def foreach_batch_function(df, epoch_id):
    props = {
        "driver": "org.postgresql.Driver",
        "user": "postgres",
        "password": "dis_workshop"
    }
    if epoch_id == 0:
        # drop all existing rows
        df.write.jdbc(url=f"jdbc:postgresql://{DB_IP}:5432/workshop",
                      table="processed_data",
                      mode="overwrite",
                      properties=props)
    else:
        # Append rows to existing rows
        df.write.jdbc(url=f"jdbc:postgresql://{DB_IP}:5432/workshop",
                      table="processed_data",
                      mode="append",
                      properties=props)


query = grouped_df.writeStream.foreachBatch(foreach_batch_function).start()

grouped_df.printSchema()

query.awaitTermination()
