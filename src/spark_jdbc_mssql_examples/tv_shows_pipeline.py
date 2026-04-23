from __future__ import annotations

import argparse
import logging
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import BooleanType, DoubleType, IntegerType, StringType, StructField, StructType

from spark_jdbc_mssql_examples.config import JdbcConfig, load_jdbc_config

LOGGER = logging.getLogger("spark_jdbc_mssql_examples")

TV_SHOW_SCHEMA = StructType(
    [
        StructField("id", IntegerType(), True),
        StructField("name", StringType(), True),
        StructField("original_name", StringType(), True),
        StructField("overview", StringType(), True),
        StructField("tagline", StringType(), True),
        StructField("in_production", BooleanType(), True),
        StructField("status", StringType(), True),
        StructField("original_language", StringType(), True),
        StructField("first_air_date", StringType(), True),
        StructField("last_air_date", StringType(), True),
        StructField("number_of_episodes", IntegerType(), True),
        StructField("number_of_seasons", IntegerType(), True),
        StructField("poster_path", StringType(), True),
        StructField("vote_average", DoubleType(), True),
        StructField("vote_count", IntegerType(), True),
        StructField("popularity", DoubleType(), True),
        StructField("origin_country", StringType(), True),
    ]
)


def create_spark_session(app_name: str = "TVShowsMSSQLPipeline", jar_path: str | None = None) -> SparkSession:
    builder = SparkSession.builder.appName(app_name)
    if jar_path:
        builder = builder.config("spark.jars", jar_path)
    return builder.getOrCreate()


def read_tv_shows(spark: SparkSession, json_path: str | Path) -> DataFrame:
    return spark.read.schema(TV_SHOW_SCHEMA).option("multiline", "true").json(str(json_path))


def transform_tv_shows(df: DataFrame) -> DataFrame:
    return (
        df.withColumn("first_air_date", F.to_date(F.nullif(F.col("first_air_date"), F.lit(""))))
        .withColumn("last_air_date", F.to_date(F.nullif(F.col("last_air_date"), F.lit(""))))
        .withColumn("origin_country", F.coalesce(F.col("origin_country"), F.lit("")))
        .select(
            "id",
            "name",
            "original_name",
            "overview",
            "tagline",
            "in_production",
            "status",
            "original_language",
            "first_air_date",
            "last_air_date",
            "number_of_episodes",
            "number_of_seasons",
            "poster_path",
            "vote_average",
            "vote_count",
            "popularity",
            "origin_country",
        )
    )


def write_to_mssql(df: DataFrame, config: JdbcConfig) -> None:
    (
        df.write.format("jdbc")
        .option("url", config.url)
        .option("dbtable", config.table)
        .option("user", config.user)
        .option("password", config.password)
        .option("driver", config.driver)
        .mode("overwrite")
        .save()
    )


def write_report_outputs(df: DataFrame, output_dir: str | Path) -> None:
    output_dir = Path(output_dir)

    canceled = df.filter(F.col("status") == "Canceled").select("name")
    popular = df.filter(F.col("popularity") > 5.0).select("name", "origin_country", "popularity")
    few_episodes = df.filter(F.col("number_of_episodes") < 100).select("name", "number_of_episodes")

    canceled.write.mode("overwrite").csv(str(output_dir / "names_canceled"), header=True)
    popular.write.mode("overwrite").csv(str(output_dir / "popularity_gt5"), header=True)
    few_episodes.write.mode("overwrite").csv(str(output_dir / "few_episodes"), header=True)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Process TV show JSON data with Spark and optionally write to MSSQL.")
    parser.add_argument("--input", default="data/tv_shows_sample.json", help="Path to source JSON file")
    parser.add_argument("--output-dir", default="output", help="Directory for CSV report outputs")
    parser.add_argument("--write-jdbc", action="store_true", help="Write transformed data to MSSQL through JDBC")
    return parser


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    args = build_parser().parse_args()

    jdbc_config = load_jdbc_config() if args.write_jdbc else None
    spark = create_spark_session(jar_path=jdbc_config.jar_path if jdbc_config else None)

    try:
        source_df = read_tv_shows(spark, args.input)
        transformed_df = transform_tv_shows(source_df)
        transformed_df.persist()

        LOGGER.info("Processed records: %s", transformed_df.count())
        write_report_outputs(transformed_df, args.output_dir)

        if jdbc_config:
            write_to_mssql(transformed_df, jdbc_config)
            LOGGER.info("Wrote transformed records to %s", jdbc_config.table)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
