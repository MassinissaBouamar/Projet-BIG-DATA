package cytech.ingestion

import org.apache.spark.sql.{Column, DataFrame, Dataset}
import org.apache.spark.sql.functions._

/**
 * Contrat qualite des courses de taxis jaunes (dictionnaire NYC TLC).
 *
 * Chaque regle a un code, une description et une gravite :
 * - bloquante : la course part en quarantaine (statut REJETE) ;
 * - alerte : la course est conservee, marquee A_VERIFIER, et le code est
 *   ajoute a la colonne alertes_qualite.
 * Une course sans motif ni alerte est VALIDE. Aucune valeur n'est imputee :
 * la donnee publiee par la TLC est conservee telle quelle.
 *
 * Le tableau complet et la justification de chaque regle sont dans
 * exo2_data_ingestion/README.md (section « Contrat qualite »).
 */
object QualityRules {

  val Rejete = "REJETE"
  val AVerifier = "A_VERIFIER"
  val Valide = "VALIDE"

  /**
   * Une regle du contrat.
   *
   * @param code        libelle ecrit dans motifs_rejet ou alertes_qualite
   * @param blocking    true si la course doit partir en quarantaine
   * @param description explication courte (documentation)
   * @param condition   expression vraie lorsque la regle est enfreinte ;
   *                    une expression NULL vaut « non enfreinte »
   */
  final case class Rule(
      code: String,
      blocking: Boolean,
      description: String,
      condition: Column
  )

  // Codes officiels du dictionnaire TLC (memes listes que les dimensions
  // de l'exercice 3, insertion.sql).
  private val KnownVendors = Seq(1, 2, 6, 7)
  private val KnownRatecodes = Seq(1, 2, 3, 4, 5, 6, 99)
  private val KnownPayments = Seq(0, 1, 2, 3, 4, 5, 6)
  private val UnknownRatecode = 99   // « Null/unknown »
  private val UnknownZone = 264      // « Unknown » dans taxi_zone_lookup.csv
  private val MaxZone = 265          // « Outside of NYC »
  private val CashPayment = 2

  // Seuils de plausibilite (alertes seulement, jamais des rejets).
  private val MaxPassengers = 6
  private val MaxDistanceMiles = 200
  private val MaxDurationSeconds = 24 * 3600

  /** Composantes tarifaires detaillees du dictionnaire TLC. */
  val FareComponents: Seq[String] = Seq(
    "fare_amount", "extra", "mta_tax", "tip_amount", "tolls_amount",
    "improvement_surcharge", "congestion_surcharge", "Airport_fee",
    "cbd_congestion_fee"
  )

  private val pickup = col("tpep_pickup_datetime")
  private val dropoff = col("tpep_dropoff_datetime")
  private val distance = col("trip_distance")
  private val total = col("total_amount")
  private val durationSeconds =
    expr("timestampdiff(SECOND, tpep_pickup_datetime, tpep_dropoff_datetime)")

  /** Ensemble ordonne des regles ; l'ordre fixe l'ordre des libelles. */
  val Rules: Seq[Rule] = Seq(
    // ---- Regles bloquantes : course inexploitable ----
    Rule("DATE_DEPART_MANQUANTE", blocking = true,
      "Date de prise en charge absente", pickup.isNull),
    Rule("DATE_ARRIVEE_MANQUANTE", blocking = true,
      "Date de depose absente", dropoff.isNull),
    Rule("DATES_INCOHERENTES", blocking = true,
      "Depose anterieure a la prise en charge", dropoff < pickup),
    Rule("DISTANCE_MANQUANTE", blocking = true,
      "Distance absente", distance.isNull),
    Rule("DISTANCE_NEGATIVE", blocking = true,
      "Distance negative", distance < 0),
    Rule("MONTANT_MANQUANT", blocking = true,
      "Montant total absent", total.isNull),

    // ---- Alertes : course conservee mais a verifier ----
    Rule("DISTANCE_NULLE", blocking = false,
      "Distance egale a 0", distance === 0),
    Rule("MONTANT_NEGATIF", blocking = false,
      "Montant total negatif (remboursement, litige)", total < 0),
    Rule("PASSAGERS_MANQUANTS", blocking = false,
      "Nombre de passagers absent", col("passenger_count").isNull),
    Rule("PASSAGERS_ZERO", blocking = false,
      "Nombre de passagers egal a 0", col("passenger_count") === 0),
    Rule("PASSAGERS_NEGATIFS", blocking = false,
      "Nombre de passagers negatif", col("passenger_count") < 0),
    Rule("FOURNISSEUR_MANQUANT", blocking = false,
      "VendorID absent", col("VendorID").isNull),
    Rule("FOURNISSEUR_INVALIDE", blocking = false,
      "VendorID hors des codes TLC 1, 2, 6, 7",
      col("VendorID").isNotNull && !col("VendorID").isin(KnownVendors: _*)),
    Rule("TARIF_MANQUANT", blocking = false,
      "RatecodeID absent", col("RatecodeID").isNull),
    Rule("TARIF_INVALIDE", blocking = false,
      "RatecodeID hors des codes TLC 1 a 6 et 99",
      col("RatecodeID").isNotNull &&
        !col("RatecodeID").isin(KnownRatecodes: _*)),
    Rule("TARIF_NON_RENSEIGNE", blocking = false,
      "RatecodeID 99 (Null/unknown dans le dictionnaire TLC)",
      col("RatecodeID") === UnknownRatecode),
    Rule("FLAG_MANQUANT", blocking = false,
      "store_and_fwd_flag absent", col("store_and_fwd_flag").isNull),
    Rule("FLAG_INVALIDE", blocking = false,
      "store_and_fwd_flag different de Y / N",
      col("store_and_fwd_flag").isNotNull &&
        !col("store_and_fwd_flag").isin("Y", "N")),
    Rule("PAIEMENT_MANQUANT", blocking = false,
      "payment_type absent", col("payment_type").isNull),
    Rule("PAIEMENT_INVALIDE", blocking = false,
      "payment_type hors des codes TLC 0 a 6",
      col("payment_type").isNotNull &&
        !col("payment_type").isin(KnownPayments: _*)),
    Rule("ZONE_DEPART_INVALIDE", blocking = false,
      "PULocationID absent ou inferieur ou egal a 0",
      col("PULocationID").isNull || col("PULocationID") <= 0),
    Rule("ZONE_ARRIVEE_INVALIDE", blocking = false,
      "DOLocationID absent ou inferieur ou egal a 0",
      col("DOLocationID").isNull || col("DOLocationID") <= 0),

    // ---- Alertes ajoutees : colonnes jusque-la non controlees ----
    Rule("ZONE_HORS_REFERENTIEL", blocking = false,
      s"PULocationID ou DOLocationID superieur a $MaxZone " +
        "(absent de taxi_zone_lookup.csv)",
      col("PULocationID") > MaxZone || col("DOLocationID") > MaxZone),
    Rule("ZONE_INCONNUE", blocking = false,
      s"Zone de depart ou d'arrivee $UnknownZone (Unknown dans le referentiel)",
      col("PULocationID") === UnknownZone ||
        col("DOLocationID") === UnknownZone),
    Rule("PASSAGERS_EXCESSIFS", blocking = false,
      s"Plus de $MaxPassengers passagers",
      col("passenger_count") > MaxPassengers),
    Rule("COMPOSANTE_NEGATIVE", blocking = false,
      "Au moins une composante tarifaire negative",
      FareComponents.map(c => col(c) < 0).reduce(_ || _)),
    Rule("MTA_TAX_HORS_BAREME", blocking = false,
      "mta_tax different de 0 ou 0,50 $ (en valeur absolue)",
      !abs(col("mta_tax")).isin(0.0, 0.5)),
    Rule("SURCHARGE_HORS_BAREME", blocking = false,
      "improvement_surcharge different de 0, 0,30 ou 1 $ (valeur absolue)",
      !abs(col("improvement_surcharge")).isin(0.0, 0.3, 1.0)),
    Rule("TARIF_NUL_MONTANT_POSITIF", blocking = false,
      "Tarif au compteur nul mais montant total positif",
      col("fare_amount") === 0 && total > 0),
    Rule("POURBOIRE_ESPECES", blocking = false,
      "Pourboire renseigne pour un paiement en especes " +
        "(non enregistre d'apres le dictionnaire TLC)",
      col("payment_type") === CashPayment && col("tip_amount") > 0),
    Rule("DUREE_NULLE", blocking = false,
      "Prise en charge et depose a la meme seconde", dropoff === pickup),
    Rule("DUREE_EXCESSIVE", blocking = false,
      "Course de plus de 24 heures", durationSeconds > MaxDurationSeconds),
    Rule("DISTANCE_EXCESSIVE", blocking = false,
      s"Distance superieure a $MaxDistanceMiles miles",
      distance > MaxDistanceMiles)
  )

  val BlockingRules: Seq[Rule] = Rules.filter(_.blocking)
  val AlertRules: Seq[Rule] = Rules.filterNot(_.blocking)

  /** Concatene les codes des regles enfreintes, separes par " | ". */
  private def labels(rules: Seq[Rule]): Column =
    concat_ws(" | ", rules.map(r => when(r.condition, lit(r.code))): _*)

  /**
   * Classe des courses deja typees.
   *
   * Ajoute motifs_rejet, alertes_qualite et statut_qualite (REJETE,
   * A_VERIFIER ou VALIDE) en gardant les 20 colonnes TripRecord intactes.
   * Les regles sont des expressions Spark SQL : Catalyst les optimise.
   */
  def classify(trips: Dataset[TripRecord]): DataFrame =
    trips
      .withColumn("motifs_rejet", labels(BlockingRules))
      .withColumn("alertes_qualite", labels(AlertRules))
      .withColumn(
        "statut_qualite",
        when(length(col("motifs_rejet")) > 0, Rejete)
          .when(length(col("alertes_qualite")) > 0, AVerifier)
          .otherwise(Valide)
      )

  /**
   * Point d'entree du pipeline : aligne les donnees brutes sur le contrat
   * de schema TripRecord, puis applique le contrat qualite.
   *
   * @throws IllegalArgumentException si une colonne obligatoire manque.
   */
  def validate(rawDF: DataFrame): DataFrame =
    classify(TripSchema.conform(rawDF))
}
