import io.circe.parser.decode
import io.circe.syntax.*
import netwatch.model.{NamedBytes, HostTraffic, Packet}
import org.apache.kafka.common.serialization.Serdes
import org.apache.kafka.common.utils.Bytes
import org.apache.kafka.streams.errors.StreamsUncaughtExceptionHandler
import org.apache.kafka.streams.kstream.{Consumed, Grouped, Materialized, Produced, TimeWindows}
import org.apache.kafka.streams.state.WindowStore
import org.apache.kafka.streams.{KafkaStreams, KeyValue, StreamsBuilder, StreamsConfig}

import java.time.format.DateTimeFormatter
import java.time.{Duration, ZoneId}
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
  val packetsFromStream = builder.stream[String, String](topic)
    .flatMapValues((key, packetJson) =>
      decode[Packet](packetJson) match {
        case Right(packet) => List(packet).asJava
        case Left(error) =>
          println(s"Unrecognized object sent $error")
          List.empty[Packet].asJava
      })

  val ipDomains = builder.table("ip-domains", Consumed.`with`(Serdes.String(), Serdes.String()))

  packetsFromStream
    .leftJoin(ipDomains, (packet, domain) =>
      Option(domain)
        .map(d => NamedBytes(d, packet.length.toLong))
        .getOrElse(NamedBytes(packet.remoteIp, packet.length.toLong))
    ).selectKey((key, domainByteTuple) =>  domainByteTuple.name)
    .mapValues[java.lang.Long]((key, tuple) => tuple.bytes)
    .groupByKey(Grouped.`with`(Serdes.String(), Serdes.Long()))
    .windowedBy(TimeWindows.ofSizeWithNoGrace(Duration.ofMinutes(1)))
    .reduce((len1, len2) => len1 + len2,
      Materialized.as[String, java.lang.Long, WindowStore[Bytes, Array[Byte]]]("bytes-per-domain")
        .withKeySerde(Serdes.String())
        .withValueSerde(Serdes.Long()))
    .toStream
    .map((windowedKey, value) => KeyValue[String, String](
      windowedKey.key(),
      HostTraffic(windowedKey.key(), windowedKey.window().start(), windowedKey.window().end(), value).asJson.noSpaces))
    .to("domain-traffic", Produced.`with`(Serdes.String(), Serdes.String()))

  packetsFromStream
    .flatMap((_, packet) =>
      packet.dnsQuery match {
        case Some(dns) => packet.dnsAnswers.map(answerIp => KeyValue.pair(answerIp, dns)).asJava
        case None => List.empty[KeyValue[String, String]].asJava
      })
    .to("ip-domains", Produced.`with`(Serdes.String(), Serdes.String()))


  packetsFromStream
    .mapValues[java.lang.Long](packet => packet.length.toLong)
    .groupByKey
    .windowedBy(TimeWindows.ofSizeWithNoGrace(Duration.ofMinutes(1)))
    .reduce((length1, length2) => length1 + length2,
      Materialized.as[String, java.lang.Long, WindowStore[Bytes, Array[Byte]]]("bytes-per-host")
        .withKeySerde(Serdes.String())
        .withValueSerde(Serdes.Long()))
    .toStream
    .map((windowedKey, value) => KeyValue[String, String](
      windowedKey.key(),
      HostTraffic(windowedKey.key(), windowedKey.window().start(), windowedKey.window().end(), value).asJson.noSpaces))
    .to("host-traffic", Produced.`with`(Serdes.String(), Serdes.String()))

  val streams = new KafkaStreams(builder.build(), props)

  streams.setUncaughtExceptionHandler(error => {
    println(s"Stream thread crashed: $error")
    StreamsUncaughtExceptionHandler.StreamThreadExceptionResponse.SHUTDOWN_CLIENT
  })

  streams.start()
  sys.addShutdownHook(streams.close())

}