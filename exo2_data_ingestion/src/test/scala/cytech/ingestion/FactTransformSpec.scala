package cytech.ingestion

import java.sql.Date
import java.time.LocalDateTime

import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.functions.lit
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import TripFixtures._

/** Tests de la branche 2 : course validee -> ligne de dw.fact_trip. */
class FactTransformSpec extends AnyFunSuite with Matchers with SparkTestSession {

  import spark.implicits._

  /** Colonnes de dw.fact_trip alimentees par Spark (exercice 3). */
  private val ExpectedColumns = Seq(
    "source_month", "source_file", "pickup_datetime", "dropoff_datetime",
    "pickup_date_key", "dropoff_date_key", "pickup_hour", "dropoff_hour",
    "pickup_location_id", "dropoff_location_id", "vendor_id", "payment_type",
    "ratecode_id", "passenger_count", "store_and_fwd_flag", "trip_distance",
    "trip_duration_seconds", "fare_amount", "tip_amount", "total_amount",
    "quality_status", "quality_alerts")

  /** Simule la jointure avec dw.dim_location : zone connue ou NULL. */
  private def facts(trips: TripRecord*)(knownZones: Set[Int]): DataFrame = {
    val classified = QualityRules.classify(trips.toDS())
    val zones = knownZones.toSeq.toDF("location_id")
    val enriched = classified
      .join(zones.withColumnRenamed("location_id", "known_pickup_id"),
        classified("PULocationID") === $"known_pickup_id", "left")
      .join(zones.withColumnRenamed("location_id", "known_dropoff_id"),
        classified("DOLocationID") === $"known_dropoff_id", "left")
    FactTransform.toFacts(enriched, "2026-01-01", "yellow_tripdata_2026-01.parquet")
  }

  private val AllZones = Set(161, 236)

  private def onlyRow(df: DataFrame): Row = {
    val rows = df.collect()
    rows should have length 1
    rows.head
  }

  test("les colonnes correspondent a dw.fact_trip, dans l'ordre") {
    facts(validTrip)(AllZones).columns.toSeq shouldBe ExpectedColumns
  }

  test("une course valide donne les cles et mesures attendues") {
    val r = onlyRow(facts(validTrip)(AllZones))
    r.getAs[Date]("source_month") shouldBe Date.valueOf("2026-01-01")
    r.getAs[String]("source_file") shouldBe "yellow_tripdata_2026-01.parquet"
    r.getAs[LocalDateTime]("pickup_datetime") shouldBe Pickup
    r.getAs[Int]("pickup_date_key") shouldBe 20260115
    r.getAs[Int]("dropoff_date_key") shouldBe 20260115
    r.getAs[Short]("pickup_hour") shouldBe 8.toShort
    r.getAs[Int]("pickup_location_id") shouldBe 161
    r.getAs[Int]("dropoff_location_id") shouldBe 236
    r.getAs[Short]("vendor_id") shouldBe 2.toShort
    r.getAs[Short]("payment_type") shouldBe 1.toShort
    r.getAs[Short]("ratecode_id") shouldBe 1.toShort
    r.getAs[Int]("passenger_count") shouldBe 1
    r.getAs[String]("store_and_fwd_flag") shouldBe "N"
    r.getAs[Int]("trip_duration_seconds") shouldBe 1350
    r.getAs[java.math.BigDecimal]("total_amount") shouldBe
      new java.math.BigDecimal("26.45")
    r.getAs[String]("quality_status") shouldBe QualityRules.Valide
    r.getAs[String]("quality_alerts") shouldBe ""
  }

  test("une course a cheval sur minuit a des cles de date differentes") {
    val trip = validTrip.copy(
      tpep_pickup_datetime = Some(LocalDateTime.of(2026, 1, 31, 23, 50)),
      tpep_dropoff_datetime = Some(LocalDateTime.of(2026, 2, 1, 0, 10)))
    val r = onlyRow(facts(trip)(AllZones))
    r.getAs[Int]("pickup_date_key") shouldBe 20260131
    r.getAs[Int]("dropoff_date_key") shouldBe 20260201
    r.getAs[Short]("dropoff_hour") shouldBe 0.toShort
  }

  test("une zone absente du referentiel pointe vers la zone 0") {
    val r = onlyRow(facts(validTrip)(Set(161)))
    r.getAs[Int]("pickup_location_id") shouldBe 161
    r.getAs[Int]("dropoff_location_id") shouldBe FactTransform.MissingZone
  }

  test("les codes absents ou inconnus des dimensions pointent vers -1") {
    val trip = validTrip.copy(VendorID = None, payment_type = Some(9L),
      RatecodeID = Some(7L))
    val r = onlyRow(facts(trip)(AllZones))
    r.getAs[Short]("vendor_id") shouldBe (-1).toShort
    r.getAs[Short]("payment_type") shouldBe (-1).toShort
    r.getAs[Short]("ratecode_id") shouldBe (-1).toShort
  }

  test("les codes officiels 99 (tarif) et 5 (paiement) sont conserves") {
    val r = onlyRow(facts(
      validTrip.copy(RatecodeID = Some(99L), payment_type = Some(5L)))(AllZones))
    r.getAs[Short]("ratecode_id") shouldBe 99.toShort
    r.getAs[Short]("payment_type") shouldBe 5.toShort
  }

  test("un flag hors Y/N devient NULL ; passagers manquants restent NULL") {
    val r = onlyRow(facts(validTrip.copy(store_and_fwd_flag = Some("X"),
      passenger_count = None))(AllZones))
    r.isNullAt(r.fieldIndex("store_and_fwd_flag")) shouldBe true
    r.isNullAt(r.fieldIndex("passenger_count")) shouldBe true
  }

  test("les alertes qualite sont recopiees dans quality_alerts") {
    val r = onlyRow(facts(validTrip.copy(trip_distance = Some(0.0)))(AllZones))
    r.getAs[String]("quality_status") shouldBe QualityRules.AVerifier
    r.getAs[String]("quality_alerts") shouldBe "DISTANCE_NULLE"
  }

  test("une colonne alertes_qualite NULL devient une chaine vide") {
    val enriched = QualityRules.classify(Seq(validTrip).toDS())
      .withColumn("alertes_qualite", lit(null).cast("string"))
      .withColumn("known_pickup_id", lit(161))
      .withColumn("known_dropoff_id", lit(236))
    val r = onlyRow(FactTransform.toFacts(enriched, "2026-01-01", "f.parquet"))
    r.getAs[String]("quality_alerts") shouldBe ""
  }
}
