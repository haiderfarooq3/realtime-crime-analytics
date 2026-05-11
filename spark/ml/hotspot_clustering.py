"""K-Means hotspot clustering on crime coordinates using PySpark MLlib, returning cluster centroids and a labeled sample."""

import logging
from typing import Tuple
from pyspark.sql import DataFrame, SparkSession
from pyspark.ml.clustering import KMeans, KMeansModel
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.sql.functions import (
    col, count, lit, row_number, sqrt, pow as spark_pow, max as spark_max,
)
from pyspark.sql.window import Window

logger = logging.getLogger(__name__)


def run_kmeans_hotspots(
    crimes_df: DataFrame,
    k: int = 10,
    max_iter: int = 50,
    seed: int = 42,
) -> Tuple[DataFrame, KMeansModel]:
    """Apply K-Means clustering to crime LATITUDE/LONGITUDE coordinates.

    Null coordinates and points outside the Chicago bounding box are filtered before fitting.
    Returns a tuple of (hotspots_df, model) where hotspots_df has columns
    (cluster_id, centroid_lat, centroid_lon, crime_count, top_crime_type) for the hotspots
    PostgreSQL table, and model is the fitted KMeansModel retained for inference reuse.
    """
    # Filter to valid Chicago coordinates only
    geo_df = (
        crimes_df
        .filter(col("LATITUDE").isNotNull() & col("LONGITUDE").isNotNull())
        .filter(col("LATITUDE").between(41.6, 42.1))
        .filter(col("LONGITUDE").between(-87.95, -87.5))
        .select(
            col("LATITUDE").cast("double").alias("LATITUDE"),
            col("LONGITUDE").cast("double").alias("LONGITUDE"),
            col("PRIMARY_TYPE"),
            col("CASE_NUMBER"),
            col("DISTRICT"),
        )
    )

    row_count = geo_df.count()
    logger.info("run_kmeans_hotspots: %d geo-valid rows for clustering (k=%d)", row_count, k)

    # Build feature vector
    assembler = VectorAssembler(
        inputCols=["LATITUDE", "LONGITUDE"],
        outputCol="features",
        handleInvalid="skip",
    )
    feature_df = assembler.transform(geo_df)

    # Fit K-Means
    kmeans = KMeans(
        k=k,
        maxIter=max_iter,
        seed=seed,
        featuresCol="features",
        predictionCol="cluster_id",
    )
    model: KMeansModel = kmeans.fit(feature_df)
    predictions = model.transform(feature_df)

    # Evaluate with silhouette score
    evaluator = ClusteringEvaluator(
        predictionCol="cluster_id",
        featuresCol="features",
        metricName="silhouette",
    )
    silhouette = evaluator.evaluate(predictions)
    logger.info("run_kmeans_hotspots: silhouette score = %.4f", silhouette)

    # ── Build per-cluster stats ──
    # Most frequent crime type per cluster via window ranking
    type_counts = (
        predictions
        .groupBy("cluster_id", "PRIMARY_TYPE")
        .agg(count("*").alias("type_count"))
    )
    window_spec = Window.partitionBy("cluster_id").orderBy(col("type_count").desc())
    top_types = (
        type_counts
        .withColumn("rn", row_number().over(window_spec))
        .filter(col("rn") == 1)
        .select("cluster_id", col("PRIMARY_TYPE").alias("top_crime_type"))
    )

    cluster_counts = (
        predictions
        .groupBy("cluster_id")
        .agg(count("*").alias("crime_count"))
    )

    # Build centroids DataFrame from model cluster centers
    spark: SparkSession = SparkSession.getActiveSession()
    centers = model.clusterCenters()
    centroids_data = [
        (int(i), float(centers[i][0]), float(centers[i][1]))
        for i in range(len(centers))
    ]
    centroids_df = spark.createDataFrame(
        centroids_data,
        ["cluster_id", "centroid_lat", "centroid_lon"],
    )

    # Compute approximate cluster radius in km. Each degree of latitude is ~111 km;
    # longitude shrinks with cosine of latitude but at Chicago's 41.8°N the factor
    # is ~0.74, so 1° lon ≈ 82 km. The simplified Pythagorean approximation is
    # accurate enough for hotspot visualization at city scale.
    radius_df = (
        predictions
        .join(centroids_df, on="cluster_id", how="left")
        .withColumn(
            "deg_dist",
            sqrt(
                spark_pow(col("LATITUDE") - col("centroid_lat"), lit(2))
                + spark_pow((col("LONGITUDE") - col("centroid_lon")) * lit(0.74), lit(2))
            ),
        )
        .groupBy("cluster_id")
        .agg(spark_max(col("deg_dist") * lit(111.0)).alias("radius_km"))
    )

    # Join centroids with cluster stats
    hotspots_df = (
        centroids_df
        .join(cluster_counts, on="cluster_id", how="left")
        .join(top_types, on="cluster_id", how="left")
        .join(radius_df, on="cluster_id", how="left")
        .withColumn("k_value", lit(k))
        .withColumn("model_version", lit(f"kmeans_k{k}_seed{seed}"))
        .orderBy("cluster_id")
    )

    return hotspots_df, model
