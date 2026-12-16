"""
spark_session.py -- one way to start Spark, with the settings from settings.py.

spark-defaults.conf (from the bundle) already loads Iceberg, defines the
catalog "lake" and turns on event logs. It deliberately leaves performance
settings at Spark's defaults; this builder sets them from settings.py, so a
measurement run and a production run use the same values unless a benchmark
overrides them on purpose through `overrides`.
"""

from pyspark.sql import SparkSession

import settings


def tuning_config():
    """The performance settings every pipeline run uses."""
    return {
        "spark.sql.shuffle.partitions": str(settings.SHUFFLE_PARTITIONS),
        "spark.sql.adaptive.enabled": str(settings.ADAPTIVE_EXECUTION).lower(),
        "spark.sql.files.maxPartitionBytes": settings.MAX_PARTITION_BYTES,
        "spark.sql.files.openCostInBytes": settings.OPEN_COST_IN_BYTES,
        "spark.sql.sources.parallelPartitionDiscovery.threshold":
            str(settings.PARALLEL_LISTING_THRESHOLD),
        "spark.sql.session.timeZone": settings.SESSION_TIME_ZONE,
        "spark.sql.parquet.compression.codec": settings.PARQUET_COMPRESSION,
    }


def build_spark(app_name, dataset=settings.DEFAULT_DATASET, overrides=None):
    """
    Start (or reuse) the Spark session for a job.

    dataset: which generated dataset the job works on; it picks the catalog's
    warehouse folder (settings.warehouse_for), so dev runs stay separate.
    overrides: optional dict of Spark settings that replace the defaults above,
    used only by the measurement jobs to time "before" configurations.
    """
    config = tuning_config()
    config[settings.CATALOG_WAREHOUSE_KEY] = settings.warehouse_for(dataset)
    if overrides:
        config.update(overrides)
    builder = SparkSession.builder.appName(app_name).master(settings.SPARK_MASTER)
    for key, value in config.items():
        builder = builder.config(key, value)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
