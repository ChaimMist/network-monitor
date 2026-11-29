ThisBuild / version := "0.1.0-SNAPSHOT"

ThisBuild / scalaVersion := "3.9.0"

val circeVersion = "0.14.17"
val scalaTestVersion = "3.2.20"

lazy val root = (project in file("."))
  .aggregate(model, capture, streams)
  .settings(name := "networkMonitor")

lazy val model = project
  .in(file("model"))
  .settings(
    name := "netwatch-model",
    libraryDependencies ++= Seq(
      "io.circe" %% "circe-core" % circeVersion,
      "io.circe" %% "circe-parser" % circeVersion,
      "org.scalatest" %% "scalatest" % scalaTestVersion % Test
    )
  )

lazy val capture = project
  .in(file("capture"))
  .dependsOn(model)
  .settings(
    name := "netwatch-capture",
    libraryDependencies ++= Seq(
      "org.apache.pekko" %% "pekko-stream" % "1.2.1",
      "org.apache.pekko" %% "pekko-connectors-kafka" % "1.1.0",
      "org.pcap4j" % "pcap4j-core" % "1.8.2",
      "org.pcap4j" % "pcap4j-packetfactory-static" % "1.8.2",
      "net.java.dev.jna" % "jna" % "5.14.0",
      "org.scalatest" %% "scalatest" % scalaTestVersion % Test
    )
  )

lazy val streams = project
  .in(file("streams"))
  .dependsOn(model)
  .settings(
    name := "netwatch-streams",
    libraryDependencies ++= Seq(
      "org.apache.kafka" % "kafka-streams" % "4.3.1",
      "org.scalatest" %% "scalatest" % scalaTestVersion % Test
    )
  )