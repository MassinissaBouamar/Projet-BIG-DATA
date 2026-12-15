package cytech.ingestion

import org.apache.spark.sql.functions.{col, lit}
import org.apache.spark.sql.types._
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import TripFixtures._

/** Tests du contrat de schema (TripSchema.conform). */
class TripSchemaSpec extends AnyFunSuite with Matchers with SparkTestSession {

  import spark.implicits._

  private def rawDF = Seq(validTrip).toDS().toDF()

  test("le schema reprend les 20 colonnes du dictionnaire TLC, dans l'ordre") {
    TripSchema.schema.fieldNames.toSeq shouldBe Seq(
      "VendorID", "tpep_pickup_datetime", "tpep_dropoff_datetime",
      "passenger_count", "trip_distance", "RatecodeID", "store_and_fwd_flag",
      "PULocationID", "DOLocationID", "payment_type", "fare_amount", "extra",
      "mta_tax", "tip_amount", "tolls_amount", "improvement_surcharge",
      "total_amount", "congestion_surcharge", "Airport_fee",
      "cbd_congestion_fee")
  }

  test("les types correspondent a ceux des Parquet TLC 2026") {
    val types = TripSchema.schema.fields.map(f => f.name -> f.dataType).toMap
    types("VendorID") shouldBe IntegerType
    types("PULocationID") shouldBe IntegerType
    types("passenger_count") shouldBe LongType
    types("RatecodeID") shouldBe LongType
    types("payment_type") shouldBe LongType
    types("tpep_pickup_datetime") shouldBe TimestampNTZType
    types("total_amount") shouldBe DoubleType
  }

  test("conform restitue la course a l'identique") {
    TripSchema.conform(rawDF).collect().toSeq shouldBe Seq(validTrip)
  }

  test("conform ignore les colonnes supplementaires et reordonne") {
    val shuffled = rawDF
      .withColumn("colonne_inconnue", lit(42))
      .select((col("total_amount") +: rawDF.columns.toSeq
        .filterNot(_ == "total_amount").map(col)) :+ col("colonne_inconnue"): _*)
    val out = TripSchema.conform(shuffled)
    out.columns.toSeq shouldBe TripSchema.schema.fieldNames.toSeq
    out.collect().toSeq shouldBe Seq(validTrip)
  }

  test("conform convertit les types numeriques des anciens fichiers") {
    // Avant 2023 la TLC publiait passenger_count et RatecodeID en double.
    val legacy = rawDF
      .withColumn("passenger_count", col("passenger_count").cast(DoubleType))
      .withColumn("RatecodeID", col("RatecodeID").cast(DoubleType))
      .withColumn("VendorID", col("VendorID").cast(LongType))
    TripSchema.conform(legacy).collect().toSeq shouldBe Seq(validTrip)
  }

  test("conform accepte airport_fee en minuscules (fichiers 2023-2024)") {
    val renamed = rawDF.withColumnRenamed("Airport_fee", "airport_fee")
    TripSchema.conform(renamed).collect().head.Airport_fee shouldBe
      validTrip.Airport_fee
  }

  test("conform complete a vide les colonnes facultatives absentes") {
    val old = rawDF.drop("cbd_congestion_fee", "Airport_fee")
    val trip = TripSchema.conform(old).collect().head
    trip.cbd_congestion_fee shouldBe None
    trip.Airport_fee shouldBe None
    trip.fare_amount shouldBe validTrip.fare_amount
  }

  test("conform echoue en listant toutes les colonnes obligatoires absentes") {
    val broken = rawDF.drop("trip_distance", "PULocationID")
    val error = intercept[IllegalArgumentException](TripSchema.conform(broken))
    error.getMessage should include("trip_distance")
    error.getMessage should include("PULocationID")
  }

  test("les valeurs manquantes deviennent None, jamais null") {
    val empty = TripRecord(None, None, None, None, None, None, None, None, None,
      None, None, None, None, None, None, None, None, None, None, None)
    TripSchema.conform(Seq(empty).toDS().toDF()).collect().head shouldBe empty
  }
}
