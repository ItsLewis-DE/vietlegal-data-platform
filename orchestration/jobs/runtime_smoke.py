"""Manual P1-01/P1-02 runtime diagnostic; no source or MinIO IO."""
import json
import socket
from tempfile import TemporaryDirectory
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("rag-runtime-smoke").getOrCreate()
try:
    loader = spark.sparkContext._jvm.java.lang.Thread.currentThread().getContextClassLoader()
    loader.loadClass("org.apache.hadoop.fs.s3a.S3AFileSystem")
    loader.loadClass("software.amazon.awssdk.services.s3.S3Client")
    socket.gethostbyname("minio")
    expected = [("vb-1", "Điều 1. Giữ nguyên nội dung."), ("vb-2", "Phụ lục")]
    with TemporaryDirectory(prefix="rag-spark-") as folder:
        spark.createDataFrame(expected, ["id", "text"]).write.parquet(folder + "/data")
        actual = [tuple(row) for row in spark.read.parquet(folder + "/data").orderBy("id").collect()]
        if actual != expected:
            raise RuntimeError("Local Parquet round trip changed the payload")
    print(json.dumps({"status": "PASS", "spark": spark.version, "rows": len(expected), "scope": "local_parquet_and_s3a_classpath"}))
finally:
    spark.stop()
