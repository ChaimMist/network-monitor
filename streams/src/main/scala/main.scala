
import io.circe.parser.decode
import netwatch.model.Packet
import org.apache.kafka.common.serialization.Serdes
import org.apache.kafka.common.utils.Bytes
import org.apache.kafka.streams.errors.StreamsUncaughtExceptionHandler
import org.apache.kafka.streams.kstream.{Materialized, TimeWindows}
import org.apache.kafka.streams.state.WindowStore
import org.apache.kafka.streams.{KafkaStreams, StreamsBuilder, StreamsConfig}

import java.time.{Duration, ZoneId}
import java.time.format.DateTimeFormatter
import java.util.Properties
import scala.jdk.CollectionConverters.*


@main
def streamsMain(): Unit = {
  val props = new Properties()
  val topic: String = "network-packets"
  val timeFormatter = DateTimeFormatter.ofPattern("HH:mm").withZone(ZoneId.systemDefault())
  
  props.put(StreamsConfig.APPLICATION_ID_CONFIG, "netwatch-streams")
  props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092")
  props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass)
  props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass)
  props.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, 1000)

  val builder = new StreamsBuilder()
  builder.stream[String, String](topic)
    .flatMapValues((key, packetJson) =>
      decode[Packet](packetJson) match {
        case Right(packet) => List(packet).asJava
        case Left(error) =>
          println(s"Unrecognized object sent $error")
          List.empty[Packet].asJava
      })
    .mapValues[java.lang.Long](packet => packet.length.toLong)
    .groupByKey
    .windowedBy(TimeWindows.ofSizeWithNoGrace(Duration.ofMinutes(1)))
    .reduce((length1, length2) => length1 + length2,
      Materialized.as[String, java.lang.Long, WindowStore[Bytes, Array[Byte]]]("bytes-per-host")
        .withKeySerde(Serdes.String())
        .withValueSerde(Serdes.Long()))
    .toStream
    .foreach((remoteIp, aggregatedLength) => 
      val startTime = timeFormatter.format(remoteIp.window().startTime)
      val endTime = timeFormatter.format(remoteIp.window().endTime)
      println(f"[$startTime - $endTime]: ${remoteIp.key()}%-35s  $aggregatedLength%,10d bytes"))

  val streams = new KafkaStreams(builder.build(), props)
  streams.start()

  streams.setUncaughtExceptionHandler(error => {
    println(s"Stream thread crashed: $error")
    StreamsUncaughtExceptionHandler.StreamThreadExceptionResponse.SHUTDOWN_CLIENT
  })
  sys.addShutdownHook(streams.close())

}