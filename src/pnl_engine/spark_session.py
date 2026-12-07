"""Local SparkSession for development. On a cluster, the session is provided by the platform."""
from __future__ import annotations

import os
import sys
from pathlib import Path

from pyspark import SparkContext
from pyspark.sql import SparkSession

_PACKAGE_PARENT = str(Path(__file__).resolve().parents[1])  # .../src


def _jvm_is_alive() -> bool:
    """True if no JVM was started yet, or the one PySpark started still answers."""
    gateway = SparkContext._gateway
    if gateway is None:
        return True
    proc = getattr(gateway, "proc", None)  # the java process PySpark launched
    if proc is not None and proc.poll() is not None:
        return False
    try:
        gateway.jvm.java.lang.System.currentTimeMillis()  # cheap round trip
        return True
    except Exception:
        return False


def _forget_dead_jvm() -> None:
    """Drop PySpark's references to a JVM that has died, so getOrCreate starts a new one.

    Without this, every call after a JVM crash fails with ConnectionRefusedError
    (WinError 10061 on Windows) until the Python kernel is restarted.
    """
    try:
        SparkContext._gateway.close()
    except Exception:
        pass
    SparkContext._gateway = None
    SparkContext._jvm = None
    SparkContext._active_spark_context = None
    SparkSession._instantiatedSession = None
    SparkSession._activeSession = None


def get_spark(app_name: str = "MarketRiskProjectionEngine", master: str = "local[*]",
              shuffle_partitions: int = 8, log_level: str = "WARN") -> SparkSession:
    # Make Python workers use the same interpreter / virtualenv as the driver, and let them
    # import this package even when it is run from the source tree (not pip-installed).
    # On a real cluster ship the code instead: pip-install the wheel on executors or --py-files.
    if not _jvm_is_alive():
        print("The Spark JVM had stopped (that is what ConnectionRefusedError means); starting a new one.\n"
              "DataFrames created before this point belonged to the old JVM: re-run the cells that build them.")
        _forget_dead_jvm()
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    paths = [p for p in os.environ.get("PYTHONPATH", "").split(os.pathsep) if p]
    if _PACKAGE_PARENT not in paths:
        os.environ["PYTHONPATH"] = os.pathsep.join([_PACKAGE_PARENT, *paths])
    spark = (
        SparkSession.builder.appName(app_name)
        .master(master)
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.driver.host", "127.0.0.1")  # advertise the same address (large task results are fetched from it)
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.driver.memory", "2g")  # only applies when this call starts the JVM
        # if a Python worker crashes, report its Python traceback instead of only "worker crashed"
        .config("spark.python.worker.faulthandler.enabled", "true")
        .config("spark.sql.execution.pyspark.udf.faulthandler.enabled", "true")
        # Arrow (pandas UDFs) on Java 17+ needs reflective access to direct buffers
        .config("spark.driver.extraJavaOptions", "-Dio.netty.tryReflectionSetAccessible=true")
        .config("spark.executor.extraJavaOptions", "-Dio.netty.tryReflectionSetAccessible=true")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel(log_level)
    return spark
