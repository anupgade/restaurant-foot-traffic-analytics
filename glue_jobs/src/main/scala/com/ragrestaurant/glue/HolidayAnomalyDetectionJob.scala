package com.ragrestaurant.glue

import com.amazonaws.services.glue.{DynamicFrame, GlueContext}
import com.amazonaws.services.glue.util.{GlueArgParser, Job, JsonOptions}
import org.apache.spark.SparkContext
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

import scala.collection.JavaConverters._

/** Holiday / event-driven foot-traffic anomaly detection.
  *
  * Rather than treating every holiday the same, this builds an *expected
  * deviation band* per (region, holiday_type): e.g. a suburban store near a
  * fireworks display and a downtown lunch spot are expected to move in
  * opposite directions on July 4th. A store's actual deviation is then
  * z-scored against that regional/holiday-type expectation - not against a
  * flat "traffic went up/down" rule - so what gets flagged is behavior that's
  * unusual *for that kind of store on that kind of day*: a closure, a bad
  * review, a broken sign, or a local event worth repeating next year.
  *
  * Required job arguments:
  *   --raw_path     s3://.../raw       (expects stores.csv, foot_traffic.csv, holiday_calendar.csv)
  *   --output_path  s3://.../processed/holiday_anomalies
  */
object HolidayAnomalyDetectionJob {

  private val ZScoreAnomalyThreshold = 1.5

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
      .withColumn("visit_date", to_date($"visit_date"))
      .withColumn("day_of_week", date_format($"visit_date", "EEEE"))

    val stores = spark.read.option("header", "true").option("inferSchema", "true")
      .csv(s"$rawPath/stores.csv")

    val holidays = spark.read.option("header", "true").option("inferSchema", "true")
      .csv(s"$rawPath/holiday_calendar.csv")
      .withColumn("date", to_date($"date"))

    val withHoliday = traffic
      .join(holidays, traffic("visit_date") === holidays("date"), "left")

    // A store's "normal" traffic for a given daypart/day-of-week, computed
    // only from non-holiday days - this is the baseline each holiday is
    // compared against.
    val weekdayBaseline = withHoliday
      .filter($"holiday_name".isNull)
      .groupBy("store_id", "daypart", "day_of_week")
      .agg(avg("visit_count").as("baseline_visits"))

    val holidayActuals = withHoliday
      .filter($"holiday_name".isNotNull)
      .join(weekdayBaseline, Seq("store_id", "daypart", "day_of_week"), "inner")
      // traffic and stores both carry a "region" column; drop the
      // traffic-side copy so the join below doesn't produce an ambiguous
      // duplicate (stores.region is the authoritative one).
      .drop("region")
      .join(stores, Seq("store_id"), "left")
      .withColumn(
        "deviation_pct",
        round((($"visit_count" - $"baseline_visits") / $"baseline_visits") * 100, 2)
      )

    // Expected deviation band per region + holiday type, e.g. "suburban
    // stores on federal_fireworks holidays run ~+80% vs. baseline, +/-15pp".
    val expectedBand = holidayActuals
      .groupBy("region", "holiday_type")
      .agg(
        round(avg("deviation_pct"), 2).as("expected_deviation_pct"),
        round(stddev("deviation_pct"), 2).as("stddev_deviation_pct")
      )

    val scored = holidayActuals
      .join(expectedBand, Seq("region", "holiday_type"))
      .withColumn(
        "z_score",
        round(
          ($"deviation_pct" - $"expected_deviation_pct") /
            when($"stddev_deviation_pct".isNull || $"stddev_deviation_pct" === 0, lit(1.0))
              .otherwise($"stddev_deviation_pct"),
          2
        )
      )
      .withColumn(
        "anomaly_flag",
        when(abs($"z_score") < ZScoreAnomalyThreshold, "WITHIN_EXPECTED_BAND")
          .when($"z_score" >= ZScoreAnomalyThreshold, "POSITIVE_ANOMALY_possible_local_event")
          .otherwise("NEGATIVE_ANOMALY_possible_closure_or_issue")
      )

    val result = scored.select(
      $"store_id", $"store_name", scored("region"), $"city", $"state",
      $"visit_date", $"daypart", $"holiday_name", $"holiday_type", $"day_of_week",
      $"visit_count", $"baseline_visits", $"deviation_pct",
      $"expected_deviation_pct", $"stddev_deviation_pct", $"z_score", $"anomaly_flag"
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
