package com.ragrestaurant.glue

import com.amazonaws.services.glue.{DynamicFrame, GlueContext}
import com.amazonaws.services.glue.util.{GlueArgParser, Job, JsonOptions}
import org.apache.spark.SparkContext
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._

import scala.collection.JavaConverters._

/** Foot-traffic-to-order conversion rate, per store/daypart.
  *
  * Joins foot-traffic visit counts against POS order counts, then flags
  * stores where high traffic is paired with weak conversion (an operational
  * problem - service speed, menu friction, staffing) versus stores that are
  * simply seeing low demand. A pure foot-traffic vendor can't tell these
  * apart without the POS side of the join.
  *
  * Required job arguments:
  *   --raw_path     s3://.../raw       (expects stores.csv, foot_traffic.csv, pos_transactions.csv)
  *   --output_path  s3://.../processed/conversion_rate
  */
object FootTrafficConversionJob {

  // Traffic and conversion within this band of the store's own baseline are
  // "normal"; outside it, they get classified as high/low.
  private val TrafficBandPct = 0.10
  private val ConversionBandPct = 0.15

  def main(sysArgs: Array[String]): Unit = {
    val args = GlueArgParser.getResolvedOptions(sysArgs, Array("JOB_NAME", "raw_path", "output_path"))

    val sc: SparkContext = new SparkContext()
    val glueContext: GlueContext = new GlueContext(sc)
    val spark: SparkSession = glueContext.getSparkSession
    Job.init(args("JOB_NAME"), glueContext, args.asJava)

    import spark.implicits._

    val rawPath = args("raw_path")
    val outputPath = args("output_path")

    val traffic = spark.read.option("header", "true").option("inferSchema", "true")
      .csv(s"$rawPath/foot_traffic.csv")
    val pos = spark.read.option("header", "true").option("inferSchema", "true")
      .csv(s"$rawPath/pos_transactions.csv")
    val stores = spark.read.option("header", "true").option("inferSchema", "true")
      .csv(s"$rawPath/stores.csv")

    val joined = traffic.as("t")
      .join(
        pos.as("p"),
        $"t.store_id" === $"p.store_id" &&
          $"t.visit_date" === $"p.transaction_date" &&
          $"t.daypart" === $"p.daypart",
        "inner"
      )
      .select(
        $"t.store_id", $"t.region", $"t.visit_date".as("business_date"), $"t.daypart",
        $"t.visit_count", $"p.order_count", $"p.revenue"
      )
      .withColumn("conversion_rate_pct", round($"order_count" / $"visit_count" * 100, 2))

    // A store's own historical average visits/conversion, per daypart -
    // the baseline each day is compared against.
    val storeWindow = Window.partitionBy("store_id", "daypart")
    val withStoreBaseline = joined
      .withColumn("store_avg_visits", avg("visit_count").over(storeWindow))
      .withColumn("store_avg_conversion_pct", avg("conversion_rate_pct").over(storeWindow))

    // Peer benchmark: what conversion looks like across stores in the same
    // region/daypart, so "low conversion" is judged against comparable stores.
    val regionWindow = Window.partitionBy("region", "daypart")
    val withRegionBenchmark = withStoreBaseline
      .withColumn("region_avg_conversion_pct", avg("conversion_rate_pct").over(regionWindow))

    val classified = withRegionBenchmark
      .withColumn(
        "traffic_level",
        when($"visit_count" >= $"store_avg_visits" * (1 + TrafficBandPct), "high")
          .when($"visit_count" <= $"store_avg_visits" * (1 - TrafficBandPct), "low")
          .otherwise("normal")
      )
      .withColumn(
        "conversion_level",
        when($"conversion_rate_pct" <= $"region_avg_conversion_pct" * (1 - ConversionBandPct), "low")
          .when($"conversion_rate_pct" >= $"region_avg_conversion_pct" * (1 + ConversionBandPct), "high")
          .otherwise("normal")
      )
      .withColumn(
        "diagnosis",
        when($"traffic_level" === "high" && $"conversion_level" === "low",
          "OPERATIONAL_ISSUE_service_speed_or_staffing")
          .when($"traffic_level" === "low" && $"conversion_level" =!= "low", "LOW_DEMAND")
          .when($"traffic_level" === "low" && $"conversion_level" === "low",
            "LOW_DEMAND_AND_WEAK_CONVERSION")
          .when($"traffic_level" === "normal" && $"conversion_level" === "low",
            "CONVERSION_DRAG_investigate_menu_or_service")
          .otherwise("NORMAL")
      )

    val result = classified.join(stores, Seq("store_id"), "left")
      .select(
        $"store_id", $"store_name", classified("region"), $"city", $"state",
        $"business_date", $"daypart", $"visit_count", $"order_count", $"revenue",
        $"conversion_rate_pct",
        round($"store_avg_visits", 1).as("store_avg_visits"),
        round($"store_avg_conversion_pct", 2).as("store_avg_conversion_pct"),
        round($"region_avg_conversion_pct", 2).as("region_avg_conversion_pct"),
        $"traffic_level", $"conversion_level", $"diagnosis"
      )

    val outputFrame = DynamicFrame(result, glueContext)
    glueContext.getSinkWithFormat(
      connectionType = "s3",
      options = JsonOptions(Map("path" -> outputPath, "partitionKeys" -> List("region"))),
      format = "parquet"
    ).writeDynamicFrame(outputFrame)

    Job.commit()
  }
}
