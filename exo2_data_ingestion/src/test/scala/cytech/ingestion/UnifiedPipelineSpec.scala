package cytech.ingestion

import org.scalatest.funsuite.AnyFunSuite

/** Choix du mois traite par le pipeline (exercice 6 : orchestration). */
class UnifiedPipelineSpec extends AnyFunSuite {

  test("sans option ni variable, le mois par defaut est janvier 2026") {
    assert(UnifiedPipeline.resolveMonth(Seq.empty, Map.empty) == "2026-01")
  }

  test("la variable PIPELINE_MONTH est prise en compte") {
    val env = Map("PIPELINE_MONTH" -> "2026-03")
    assert(UnifiedPipeline.resolveMonth(Seq.empty, env) == "2026-03")
  }

  test("l'option --month est prioritaire sur la variable d'environnement") {
    val env = Map("PIPELINE_MONTH" -> "2026-03")
    val args = Seq("--dry-run", "--month=2026-02")
    assert(UnifiedPipeline.resolveMonth(args, env) == "2026-02")
  }

  test("un mois mal forme est refuse") {
    Seq("2026-13", "2026-1", "26-01", "2026_01", "janvier").foreach { m =>
      intercept[IllegalArgumentException] {
        UnifiedPipeline.resolveMonth(Seq(s"--month=$m"), Map.empty)
      }
    }
  }
}
