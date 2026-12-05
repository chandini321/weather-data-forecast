#!/usr/bin/env python3

import os, datetime, sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_unixtime, lit, to_timestamp

def main():
    # —────────────── CONFIG ─────────────────────────────────────────
    project      = "pioneering-flow-436606-t9"
    dataset      = "forecast"
    table        = "weather_analytics"
    temp_bucket  = "bq-temp-project"
    bucket       = "weather-data-project"  
    source_date  = sys.argv[1] if len(sys.argv) > 1 else datetime.date.today().strftime("%Y-%m-%d")
    input_path   = f"gs://{bucket}/weather/{source_date}/forecast.csv"

    # —──────────── SPARK SESSION ───────────────────────────────────
    spark = (
        SparkSession.builder
          .appName("WeatherDataProcessing")
          .getOrCreate()
    )

    # —────────────── READ & INFER ──────────────────────────────────
    df = (
        spark.read
             .option("header", True)
             .option("quote", '"')
             .option("sep", ",")
             .option("inferSchema", True)
             .csv(input_path)
    )

    # OpenWeather omits this field from the CSV when no forecast row has rain.
    rain_3h = (
        col("`rain.3h`").cast("double")
        if "rain.3h" in df.columns
        else lit(None).cast("double")
    )

    # —────────── CAST & RENAME ─────────────────────────────────────
    df2 = (
        df
        .withColumn("dt", from_unixtime(col("dt")).cast("timestamp"))
        .withColumn("dt_txt", to_timestamp(col("dt_txt"), "yyyy-MM-dd HH:mm:ss"))
        .select(
            col("dt").alias("dt"),
            col("dt_txt").alias("forecast_time"),
            col("weather").alias("weather"),
            col("visibility").cast("int").alias("visibility"),
            col("pop").cast("double").alias("pop"),
            col("`main.temp`").cast("double").alias("temp"),
            col("`main.feels_like`").cast("double").alias("feels_like"),
            col("`main.temp_min`").cast("double").alias("min_temp"),
            col("`main.temp_max`").cast("double").alias("max_temp"),
            col("`main.pressure`").cast("long").alias("pressure"),
            col("`main.sea_level`").cast("long").alias("sea_level"),
            col("`main.grnd_level`").cast("long").alias("ground_level"),
            col("`main.humidity`").cast("long").alias("humidity"),
            col("`main.temp_kf`").cast("double").alias("temp_kf"),
            col("`clouds.all`").cast("long").alias("clouds_all"),
            col("`wind.speed`").cast("double").alias("wind_speed"),
            col("`wind.deg`").cast("long").alias("wind_deg"),
            col("`wind.gust`").cast("double").alias("wind_gust"),
            col("`sys.pod`").alias("sys_pod"),
            rain_3h.alias("rain_3h"),
        )
    )

    # —────────── WRITE TO BIGQUERY ─────────────────────────────────
    (
        df2.write
           .format("bigquery")
           .option("table", f"{project}.{dataset}.{table}")
           .option("temporaryGcsBucket", temp_bucket)
           .option("createDisposition", "CREATE_IF_NEEDED")
           .option("writeDisposition", "WRITE_APPEND")
           .save()
    )

    spark.stop()

if __name__ == "__main__":
    main()
