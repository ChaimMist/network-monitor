ThisBuild / version := "0.1.0-SNAPSHOT"

ThisBuild / scalaVersion := "3.9.0"

lazy val root = (project in file("."))
  .settings(
    name := "networkMonitor"
  )

libraryDependencies += "org.apache.pekko" %% "pekko-stream" % "1.2.1"
libraryDependencies += "org.scalatest" %% "scalatest" % "3.2.19" % Test
libraryDependencies ++= Seq(
  "org.pcap4j"       % "pcap4j-core"                 % "1.8.2",
  "org.pcap4j"       % "pcap4j-packetfactory-static" % "1.8.2",
  "net.java.dev.jna" % "jna"                         % "5.14.0"
)