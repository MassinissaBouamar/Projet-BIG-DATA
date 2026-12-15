package cytech.ingestion

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

/**
 * Branche 2 : passage d'une course validee aux colonnes de dw.fact_trip
 * (modele en flocon de l'exercice 3).
 *
 * Fonction pure sur DataFrame : elle ne lit ni RustFS ni PostgreSQL, ce qui
 * permet de la tester sans infrastructure.
 */
object FactTransform {

  // Codes presents dans les dimensions dw.dim_vendor, dw.dim_payment et
  // dw.dim_ratecode (insertion.sql). Tout autre code pointe vers -1.
  private val DimVendors = Seq(1, 2, 6, 7)
  private val DimPayments = Seq(0, 1, 2, 3, 4, 5, 6)
  private val DimRatecodes = Seq(1, 2, 3, 4, 5, 6, 99)

  /** Membre « manquant / invalide » des dimensions de codes. */
  val MissingCode: Int = -1

  /** Zone de substitution de dw.dim_location (Unknown / invalid). */
  val MissingZone: Int = 0

  private def codeOrMissing(column: String, known: Seq[Int]) =
    when(col(column).cast("int").isin(known: _*), col(column).cast("smallint"))
      .otherwise(lit(MissingCode).cast("smallint"))

  /**
   * Construit les lignes de faits.
   *
   * @param enriched    courses validees, avec les colonnes known_pickup_id et
   *                    known_dropoff_id (zone trouvee dans dw.dim_location,
   *                    sinon NULL)
   * @param sourceMonth premier jour du mois traite, format AAAA-MM-JJ
   * @param sourceFile  nom du fichier Parquet source
   * @return un DataFrame aux colonnes de dw.fact_trip (hors trip_id et
   *         ingested_at, generes par PostgreSQL)
   */
  def toFacts(
      enriched: DataFrame,
      sourceMonth: String,
      sourceFile: String
  ): DataFrame =
    enriched.select(
      to_date(lit(sourceMonth)).alias("source_month"),
      lit(sourceFile).alias("source_file"),
      col("tpep_pickup_datetime").alias("pickup_datetime"),
      col("tpep_dropoff_datetime").alias("dropoff_datetime"),
      date_format(col("tpep_pickup_datetime"), "yyyyMMdd")
        .cast("int").alias("pickup_date_key"),
      date_format(col("tpep_dropoff_datetime"), "yyyyMMdd")
        .cast("int").alias("dropoff_date_key"),
      hour(col("tpep_pickup_datetime"))
        .cast("smallint").alias("pickup_hour"),
      hour(col("tpep_dropoff_datetime"))
        .cast("smallint").alias("dropoff_hour"),
      coalesce(col("known_pickup_id"), lit(MissingZone))
        .cast("int").alias("pickup_location_id"),
      coalesce(col("known_dropoff_id"), lit(MissingZone))
        .cast("int").alias("dropoff_location_id"),
      codeOrMissing("VendorID", DimVendors).alias("vendor_id"),
      codeOrMissing("payment_type", DimPayments).alias("payment_type"),
      codeOrMissing("RatecodeID", DimRatecodes).alias("ratecode_id"),
      col("passenger_count").cast("int").alias("passenger_count"),
      when(col("store_and_fwd_flag").isin("Y", "N"), col("store_and_fwd_flag"))
        .otherwise(lit(null).cast("string")).alias("store_and_fwd_flag"),
      col("trip_distance").cast("double").alias("trip_distance"),
      expr("timestampdiff(SECOND, tpep_pickup_datetime, " +
        "tpep_dropoff_datetime)")
        .cast("int").alias("trip_duration_seconds"),
      col("fare_amount").cast("decimal(14,2)").alias("fare_amount"),
      col("tip_amount").cast("decimal(14,2)").alias("tip_amount"),
      col("total_amount").cast("decimal(14,2)").alias("total_amount"),
      col("statut_qualite").alias("quality_status"),
      coalesce(col("alertes_qualite"), lit("")).alias("quality_alerts")
    )
}
