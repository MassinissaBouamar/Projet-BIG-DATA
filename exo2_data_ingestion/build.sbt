ThisBuild / version := "0.1.0-SNAPSHOT"

ThisBuild / scalaVersion := "2.13.18"

lazy val root = (project in file("."))
  .settings(
    name := "exo2_data_ingestion",
    // `sbt run` lance directement le pipeline unifie (branches 1 et 2).
    Compile / run / mainClass := Some("cytech.ingestion.UnifiedPipeline"),
    // Les tests creent une SparkSession locale : JVM separee et memes
    // options d'acces Java que pour `run` (Java 17).
    Test / fork := true,
    Test / javaOptions ++= Seq(
      "--add-opens=java.base/sun.util.calendar=ALL-UNNAMED",
      "--add-exports=java.base/sun.nio.ch=ALL-UNNAMED"
    )
  )

// https://mvnrepository.com/artifact/org.apache.spark/spark-core
libraryDependencies += "org.apache.spark" %% "spark-core" % "4.2.0"
// https://mvnrepository.com/artifact/org.apache.spark/spark-sql
libraryDependencies += "org.apache.spark" %% "spark-sql" % "4.2.0"
// Source: https://mvnrepository.com/artifact/org.apache.spark/spark-hadoop-cloud
libraryDependencies += "org.apache.spark" %% "spark-hadoop-cloud" % "4.2.0"
libraryDependencies += "org.scalatest" %% "scalatest" % "3.2.19" % Test
libraryDependencies += "org.postgresql" % "postgresql" % "42.7.14"
 // Executer Spark dans une JVM separee de SBT
Compile / run / fork := true

// Autoriser les acces Java necessaires a Spark
Compile / run / javaOptions ++= Seq(
  "--add-opens=java.base/sun.util.calendar=ALL-UNNAMED",
  "--add-exports=java.base/sun.nio.ch=ALL-UNNAMED"
)

// Exercice 6 : `sbt packageJob` copie le jar du projet et toutes ses
// dependances dans target/job/lib. Airflow lance ensuite le job avec
// `java -cp "target/job/lib/*" <classe>`, sans sbt dans le conteneur.
lazy val packageJob = taskKey[File]("Prepare target/job/lib pour Airflow")

packageJob := {
  val dest = target.value / "job" / "lib"
  IO.delete(dest)
  val jars = (Runtime / fullClasspathAsJars).value.map(_.data)
  jars.foreach(jar => IO.copyFile(jar, dest / jar.getName))
  streams.value.log.info(s"${jars.size} jars copies dans $dest")
  dest
}
