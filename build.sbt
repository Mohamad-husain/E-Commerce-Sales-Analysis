ThisBuild / version := "0.1.0-SNAPSHOT"
ThisBuild / scalaVersion := "2.13.18"

lazy val root = (project in file("."))
  .settings(
    name := "ecommerce-sales-analysis",
    libraryDependencies += "org.apache.spark" %% "spark-sql" % "4.2.0",
    libraryDependencies += "org.apache.spark" %% "spark-sql-kafka-0-10" % "4.2.0",
    libraryDependencies += "org.apache.poi" % "poi-ooxml" % "6.0.0",
    libraryDependencies += "org.apache.kafka" % "kafka-clients" % "4.4.0",
    libraryDependencies += "org.mongodb" % "mongodb-driver-sync" % "5.1.4",
    libraryDependencies += "org.mongodb.spark" %% "mongo-spark-connector" % "11.1.0" % Test,
    libraryDependencies += "com.fasterxml.jackson.core" % "jackson-databind" % "2.23.0"
  )
