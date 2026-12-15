package cytech.ingestion

import java.time.LocalDateTime

import org.apache.spark.sql.{Column, DataFrame, Dataset, Encoder, Encoders}
import org.apache.spark.sql.functions.{col, lit}
import org.apache.spark.sql.types.StructType

/**
 * Une course de taxi jaune telle que decrite par le dictionnaire NYC TLC.
 *
 * Les noms et l'ordre des champs reprennent exactement ceux des fichiers
 * Parquet mensuels : le Parquet produit par la branche 1 garde donc le meme
 * schema que la source. Tous les champs sont des Option car la TLC publie
 * des valeurs manquantes sur chaque colonne (aucun `null` dans notre code).
 *
 * Les horodatages sont des `LocalDateTime` : Spark lit ces colonnes en
 * TIMESTAMP_NTZ (heure locale de New York, sans fuseau), ce type evite
 * toute conversion de fuseau horaire.
 */
final case class TripRecord(
    VendorID: Option[Int],
    tpep_pickup_datetime: Option[LocalDateTime],
    tpep_dropoff_datetime: Option[LocalDateTime],
    passenger_count: Option[Long],
    trip_distance: Option[Double],
    RatecodeID: Option[Long],
    store_and_fwd_flag: Option[String],
    PULocationID: Option[Int],
    DOLocationID: Option[Int],
    payment_type: Option[Long],
    fare_amount: Option[Double],
    extra: Option[Double],
    mta_tax: Option[Double],
    tip_amount: Option[Double],
    tolls_amount: Option[Double],
    improvement_surcharge: Option[Double],
    total_amount: Option[Double],
    congestion_surcharge: Option[Double],
    Airport_fee: Option[Double],
    cbd_congestion_fee: Option[Double]
)

/**
 * Contrat de schema des donnees brutes (« parse, don't validate »).
 *
 * `conform` transforme un DataFrame lu depuis RustFS en Dataset[TripRecord] :
 * le job echoue des la lecture si une colonne obligatoire manque, au lieu
 * d'echouer plus loin a l'execution.
 */
object TripSchema {

  implicit val tripEncoder: Encoder[TripRecord] = Encoders.product[TripRecord]

  /** Schema Spark derive de la case class (source unique de verite). */
  val schema: StructType = tripEncoder.schema

  /**
   * Colonnes facultatives : absentes des fichiers anterieurs a leur
   * introduction par la TLC (cbd_congestion_fee depuis janvier 2025,
   * Airport_fee depuis 2021). Elles sont alors remplies a vide.
   */
  val OptionalColumns: Set[String] =
    Set("congestion_surcharge", "Airport_fee", "cbd_congestion_fee")

  /** Colonnes sans lesquelles une course ne peut pas etre interpretee. */
  val RequiredColumns: Seq[String] =
    schema.fieldNames.toSeq.filterNot(OptionalColumns.contains)

  /**
   * Aligne un DataFrame brut sur le contrat TripRecord.
   *
   * - verifie la presence des colonnes obligatoires (comparaison insensible
   *   a la casse, comme Spark : `airport_fee` est accepte) ;
   * - ajoute a vide les colonnes facultatives absentes ;
   * - convertit chaque colonne vers le type du contrat (par exemple un
   *   passenger_count publie en double dans d'anciens fichiers) ;
   * - ignore les colonnes supplementaires.
   *
   * @throws IllegalArgumentException si une colonne obligatoire manque.
   */
  def conform(raw: DataFrame): Dataset[TripRecord] = {
    val present = raw.columns.map(c => c.toLowerCase -> c).toMap

    val missing = RequiredColumns.filterNot(c => present.contains(c.toLowerCase))
    require(
      missing.isEmpty,
      s"Colonnes obligatoires manquantes : ${missing.mkString(", ")}"
    )

    val aligned: Seq[Column] = schema.fields.toSeq.map { field =>
      val source = present.get(field.name.toLowerCase) match {
        case Some(actualName) => col(s"`$actualName`")
        case None             => lit(null)
      }
      source.cast(field.dataType).alias(field.name)
    }

    raw.select(aligned: _*).as[TripRecord]
  }
}
