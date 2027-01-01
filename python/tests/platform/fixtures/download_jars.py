"""Make Spark download the Delta Lake JARs into its cache, by starting it once.

Does nothing where ``delta-spark`` is not installed: such a builder needs no JARs.
"""

import importlib.util


def main() -> None:
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession

    builder = SparkSession.builder.appName("feldera-download-jars").master("local[1]")
    configure_spark_with_delta_pip(builder).getOrCreate().stop()


if __name__ == "__main__" and importlib.util.find_spec("delta") is not None:
    main()
