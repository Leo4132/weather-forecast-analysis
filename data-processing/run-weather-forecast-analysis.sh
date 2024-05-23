#!/bin/sh

# Make sure to download the correct Postgres JDBC driver and put it your home directory.
# https://jdbc.postgresql.org/download/
spark-submit \
    --master yarn \
    --jars ~/postgresql-42.7.3.jar \
    ~/weather-forecast-analysis/data-processing/process-weather-data.py
