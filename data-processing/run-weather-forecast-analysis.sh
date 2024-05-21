#!/bin/sh
spark-submit \
    --master yarn \
    --deploy-mode client \
    --jars postgresql-42.7.3.jar \
    ~/weather-forecast-analysis/data-collection/spark2test.py
