package cytech.ingestion

import java.time.LocalDateTime

import org.apache.spark.sql.SparkSession
import org.scalatest.{BeforeAndAfterAll, Suite}

/** SparkSession locale partagee par les suites de tests (aucun acces reseau). */
trait SparkTestSession extends BeforeAndAfterAll { self: Suite =>

  lazy val spark: SparkSession = SparkSession.builder()
    .appName("exo2-tests")
    .master("local[1]")
    .config("spark.sql.session.timeZone", "America/New_York")
    .config("spark.sql.shuffle.partitions", "1")
    .config("spark.ui.enabled", "false")
    .getOrCreate()

  override def beforeAll(): Unit = {
    super.beforeAll()
    spark.sparkContext.setLogLevel("ERROR")
  }

  override def afterAll(): Unit = {
    try spark.stop()
    finally super.afterAll()
  }
}

/** Jeux de donnees de test. */
object TripFixtures {

  val Pickup: LocalDateTime = LocalDateTime.of(2026, 1, 15, 8, 30, 0)
  val Dropoff: LocalDateTime = LocalDateTime.of(2026, 1, 15, 8, 52, 30)

  /** Course conforme a toutes les regles du contrat. */
  val validTrip: TripRecord = TripRecord(
    VendorID = Some(2),
    tpep_pickup_datetime = Some(Pickup),
    tpep_dropoff_datetime = Some(Dropoff),
    passenger_count = Some(1L),
    trip_distance = Some(3.2),
    RatecodeID = Some(1L),
    store_and_fwd_flag = Some("N"),
    PULocationID = Some(161),
    DOLocationID = Some(236),
    payment_type = Some(1L),
    fare_amount = Some(17.7),
    extra = Some(0.0),
    mta_tax = Some(0.5),
    tip_amount = Some(4.0),
    tolls_amount = Some(0.0),
    improvement_surcharge = Some(1.0),
    total_amount = Some(26.45),
    congestion_surcharge = Some(2.5),
    Airport_fee = Some(0.0),
    cbd_congestion_fee = Some(0.75)
  )
}
