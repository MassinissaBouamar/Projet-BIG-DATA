package cytech.ingestion

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions.col
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import TripFixtures._

/** Tests du contrat qualite (QualityRules). */
class QualityRulesSpec extends AnyFunSuite with Matchers with SparkTestSession {

  import spark.implicits._

  /** Classe des courses et renvoie (statut, motifs, alertes) par ligne. */
  private def classify(trips: TripRecord*): Seq[(String, Seq[String], Seq[String])] =
    QualityRules.classify(trips.toDS())
      .select("statut_qualite", "motifs_rejet", "alertes_qualite")
      .as[(String, String, String)]
      .collect()
      .toSeq
      .map { case (statut, motifs, alertes) =>
        (statut, split(motifs), split(alertes))
      }

  private def split(labels: String): Seq[String] =
    labels.split(" \\| ").toSeq.filter(_.nonEmpty)

  private def single(trip: TripRecord) = classify(trip).head

  private def assertAlert(trip: TripRecord, code: String): Unit = {
    val (statut, motifs, alertes) = single(trip)
    motifs shouldBe empty
    alertes should contain(code)
    statut shouldBe QualityRules.AVerifier
  }

  private def assertRejected(trip: TripRecord, code: String): Unit = {
    val (statut, motifs, _) = single(trip)
    motifs should contain(code)
    statut shouldBe QualityRules.Rejete
  }

  // ---------------------------------------------------------------------
  // Structure du contrat
  // ---------------------------------------------------------------------

  test("les codes de regle sont uniques") {
    val codes = QualityRules.Rules.map(_.code)
    codes.distinct.size shouldBe codes.size
  }

  test("une course conforme est VALIDE, sans motif ni alerte") {
    single(validTrip) shouldBe ((QualityRules.Valide, Nil, Nil))
  }

  test("classify conserve les 20 colonnes source et ajoute 3 colonnes") {
    val out = QualityRules.classify(Seq(validTrip).toDS())
    out.columns.toSeq shouldBe
      TripSchema.schema.fieldNames.toSeq ++
        Seq("motifs_rejet", "alertes_qualite", "statut_qualite")
  }

  test("classify ne supprime ni ne duplique aucune ligne") {
    val trips = Seq(
      validTrip,
      validTrip.copy(tpep_pickup_datetime = None),
      validTrip.copy(trip_distance = Some(0.0))
    )
    QualityRules.classify(trips.toDS()).count() shouldBe 3
  }

  // ---------------------------------------------------------------------
  // Regles bloquantes
  // ---------------------------------------------------------------------

  test("date de depart manquante : REJETE") {
    assertRejected(validTrip.copy(tpep_pickup_datetime = None),
      "DATE_DEPART_MANQUANTE")
  }

  test("date d'arrivee manquante : REJETE") {
    assertRejected(validTrip.copy(tpep_dropoff_datetime = None),
      "DATE_ARRIVEE_MANQUANTE")
  }

  test("arrivee avant le depart : REJETE") {
    assertRejected(
      validTrip.copy(tpep_dropoff_datetime = Some(Pickup.minusMinutes(12))),
      "DATES_INCOHERENTES")
  }

  test("distance manquante : REJETE") {
    assertRejected(validTrip.copy(trip_distance = None), "DISTANCE_MANQUANTE")
  }

  test("distance negative : REJETE") {
    assertRejected(validTrip.copy(trip_distance = Some(-1.5)),
      "DISTANCE_NEGATIVE")
  }

  test("montant total manquant : REJETE") {
    assertRejected(validTrip.copy(total_amount = None), "MONTANT_MANQUANT")
  }

  test("plusieurs motifs bloquants sont tous listes, dans l'ordre du contrat") {
    val (statut, motifs, _) = single(
      validTrip.copy(trip_distance = None, total_amount = None))
    statut shouldBe QualityRules.Rejete
    motifs shouldBe Seq("DISTANCE_MANQUANTE", "MONTANT_MANQUANT")
  }

  test("un rejet prime sur les alertes, qui restent tracees") {
    val (statut, motifs, alertes) = single(
      validTrip.copy(tpep_pickup_datetime = None, passenger_count = None))
    statut shouldBe QualityRules.Rejete
    motifs shouldBe Seq("DATE_DEPART_MANQUANTE")
    alertes should contain("PASSAGERS_MANQUANTS")
  }

  // ---------------------------------------------------------------------
  // Alertes historiques (contrat initial du groupe)
  // ---------------------------------------------------------------------

  test("distance nulle : alerte") {
    assertAlert(validTrip.copy(trip_distance = Some(0.0)), "DISTANCE_NULLE")
  }

  test("montant total negatif : alerte") {
    assertAlert(validTrip.copy(total_amount = Some(-26.45)), "MONTANT_NEGATIF")
  }

  test("passagers manquants, nuls ou negatifs : alertes distinctes") {
    assertAlert(validTrip.copy(passenger_count = None), "PASSAGERS_MANQUANTS")
    assertAlert(validTrip.copy(passenger_count = Some(0L)), "PASSAGERS_ZERO")
    assertAlert(validTrip.copy(passenger_count = Some(-1L)), "PASSAGERS_NEGATIFS")
  }

  test("fournisseur manquant ou hors codes TLC : alerte") {
    assertAlert(validTrip.copy(VendorID = None), "FOURNISSEUR_MANQUANT")
    assertAlert(validTrip.copy(VendorID = Some(5)), "FOURNISSEUR_INVALIDE")
  }

  test("les 4 fournisseurs du dictionnaire TLC sont acceptes") {
    Seq(1, 2, 6, 7).foreach { v =>
      single(validTrip.copy(VendorID = Some(v)))._1 shouldBe QualityRules.Valide
    }
  }

  test("code tarifaire manquant, invalide ou 99 : alerte") {
    assertAlert(validTrip.copy(RatecodeID = None), "TARIF_MANQUANT")
    assertAlert(validTrip.copy(RatecodeID = Some(7L)), "TARIF_INVALIDE")
    val (_, _, alertes) = single(validTrip.copy(RatecodeID = Some(99L)))
    alertes shouldBe Seq("TARIF_NON_RENSEIGNE")
  }

  test("store_and_fwd_flag manquant ou different de Y/N : alerte") {
    assertAlert(validTrip.copy(store_and_fwd_flag = None), "FLAG_MANQUANT")
    assertAlert(validTrip.copy(store_and_fwd_flag = Some("X")), "FLAG_INVALIDE")
    single(validTrip.copy(store_and_fwd_flag = Some("Y")))._1 shouldBe
      QualityRules.Valide
  }

  test("type de paiement manquant ou hors codes 0 a 6 : alerte") {
    assertAlert(validTrip.copy(payment_type = None), "PAIEMENT_MANQUANT")
    assertAlert(validTrip.copy(payment_type = Some(9L)), "PAIEMENT_INVALIDE")
  }

  test("le paiement 0 (Flex Fare) est un code TLC valide") {
    single(validTrip.copy(payment_type = Some(0L)))._1 shouldBe
      QualityRules.Valide
  }

  test("zone de depart ou d'arrivee manquante ou <= 0 : alerte") {
    assertAlert(validTrip.copy(PULocationID = None), "ZONE_DEPART_INVALIDE")
    assertAlert(validTrip.copy(PULocationID = Some(0)), "ZONE_DEPART_INVALIDE")
    assertAlert(validTrip.copy(DOLocationID = None), "ZONE_ARRIVEE_INVALIDE")
    assertAlert(validTrip.copy(DOLocationID = Some(-3)), "ZONE_ARRIVEE_INVALIDE")
  }

  // ---------------------------------------------------------------------
  // Alertes ajoutees (colonnes non controlees auparavant)
  // ---------------------------------------------------------------------

  test("zone au-dela de 265 (absente du referentiel) : alerte") {
    assertAlert(validTrip.copy(DOLocationID = Some(266)),
      "ZONE_HORS_REFERENTIEL")
  }

  test("zone 264 (Unknown) : alerte ; zones 1 et 265 acceptees") {
    assertAlert(validTrip.copy(PULocationID = Some(264)), "ZONE_INCONNUE")
    single(validTrip.copy(PULocationID = Some(1), DOLocationID = Some(265)))
      ._1 shouldBe QualityRules.Valide
  }

  test("plus de 6 passagers : alerte ; 6 passagers acceptes") {
    assertAlert(validTrip.copy(passenger_count = Some(9L)),
      "PASSAGERS_EXCESSIFS")
    single(validTrip.copy(passenger_count = Some(6L)))._1 shouldBe
      QualityRules.Valide
  }

  test("chaque composante tarifaire negative declenche COMPOSANTE_NEGATIVE") {
    val negatives = Seq(
      validTrip.copy(fare_amount = Some(-1.0)),
      validTrip.copy(extra = Some(-1.0)),
      validTrip.copy(tip_amount = Some(-1.0)),
      validTrip.copy(tolls_amount = Some(-1.0)),
      validTrip.copy(congestion_surcharge = Some(-2.5)),
      validTrip.copy(Airport_fee = Some(-1.75)),
      validTrip.copy(cbd_congestion_fee = Some(-0.75))
    )
    classify(negatives: _*).foreach { case (statut, motifs, alertes) =>
      motifs shouldBe empty
      alertes should contain("COMPOSANTE_NEGATIVE")
      statut shouldBe QualityRules.AVerifier
    }
    QualityRules.FareComponents should have size 9
  }

  test("une annulation (montants negatifs aux baremes) n'est pas hors bareme") {
    val (_, _, alertes) = single(validTrip.copy(
      mta_tax = Some(-0.5), improvement_surcharge = Some(-1.0)))
    alertes should contain("COMPOSANTE_NEGATIVE")
    alertes should not contain "MTA_TAX_HORS_BAREME"
    alertes should not contain "SURCHARGE_HORS_BAREME"
  }

  test("mta_tax hors bareme (0 ou 0,50 $) : alerte") {
    assertAlert(validTrip.copy(mta_tax = Some(0.8)), "MTA_TAX_HORS_BAREME")
    single(validTrip.copy(mta_tax = Some(0.0)))._1 shouldBe QualityRules.Valide
  }

  test("improvement_surcharge hors bareme (0, 0,30 ou 1 $) : alerte") {
    assertAlert(validTrip.copy(improvement_surcharge = Some(0.5)),
      "SURCHARGE_HORS_BAREME")
    single(validTrip.copy(improvement_surcharge = Some(0.3)))._1 shouldBe
      QualityRules.Valide
  }

  test("tarif nul avec montant total positif : alerte") {
    assertAlert(validTrip.copy(fare_amount = Some(0.0)),
      "TARIF_NUL_MONTANT_POSITIF")
  }

  test("pourboire declare sur un paiement en especes : alerte") {
    assertAlert(validTrip.copy(payment_type = Some(2L)), "POURBOIRE_ESPECES")
    single(validTrip.copy(payment_type = Some(2L), tip_amount = Some(0.0)))
      ._1 shouldBe QualityRules.Valide
  }

  test("duree nulle : alerte") {
    assertAlert(validTrip.copy(tpep_dropoff_datetime = Some(Pickup)),
      "DUREE_NULLE")
  }

  test("duree superieure a 24 h : alerte ; 24 h exactement acceptees") {
    assertAlert(
      validTrip.copy(tpep_dropoff_datetime = Some(Pickup.plusHours(30))),
      "DUREE_EXCESSIVE")
    single(validTrip.copy(tpep_dropoff_datetime = Some(Pickup.plusHours(24))))
      ._1 shouldBe QualityRules.Valide
  }

  test("distance superieure a 200 miles : alerte") {
    assertAlert(validTrip.copy(trip_distance = Some(350.0)),
      "DISTANCE_EXCESSIVE")
  }

  test("les composantes facultatives absentes ne declenchent aucune alerte") {
    single(validTrip.copy(congestion_surcharge = None, Airport_fee = None,
      cbd_congestion_fee = None))._1 shouldBe QualityRules.Valide
  }

  // ---------------------------------------------------------------------
  // validate : schema brut -> contrat
  // ---------------------------------------------------------------------

  test("validate accepte un DataFrame brut et produit les memes statuts") {
    val raw: DataFrame = Seq(validTrip, validTrip.copy(total_amount = None))
      .toDS().toDF()
    QualityRules.validate(raw)
      .select("statut_qualite").as[String].collect().toSeq shouldBe
      Seq(QualityRules.Valide, QualityRules.Rejete)
  }

  test("validate echoue si une colonne obligatoire manque") {
    val raw = Seq(validTrip).toDS().toDF().drop("total_amount")
    val error = intercept[IllegalArgumentException](QualityRules.validate(raw))
    error.getMessage should include("total_amount")
  }

  test("statut_qualite ne prend que les 3 valeurs du contrat") {
    val out = QualityRules.classify(Seq(
      validTrip, validTrip.copy(trip_distance = Some(0.0)),
      validTrip.copy(total_amount = None)).toDS())
    out.select(col("statut_qualite")).as[String].collect().toSet shouldBe
      Set(QualityRules.Valide, QualityRules.AVerifier, QualityRules.Rejete)
  }
}
