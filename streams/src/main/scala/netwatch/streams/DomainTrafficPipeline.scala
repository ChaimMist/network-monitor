package netwatch.streams

import io.circe.syntax.EncoderOps
import netwatch.model.{HostTraffic, NamedBytes, Packet}
import org.apache.kafka.common.serialization.Serdes
import org.apache.kafka.common.utils.Bytes
import org.apache.kafka.streams.KeyValue
import org.apache.kafka.streams.kstream.*
import org.apache.kafka.streams.state.WindowStore

import java.time.Duration

object DomainTrafficPipeline {

  def apply(packetsStream: KStream[String, Packet], ipDomainsTable: GlobalKTable[String, String]): Unit =
    packetsStream
      .leftJoin(ipDomainsTable,
        (_: String, packet: Packet) => packet.remoteIp,
        (packet, domain) => Option(domain)
          .map(d => NamedBytes(d, packet.length.toLong))
          .getOrElse(NamedBytes(packet.remoteIp, packet.length.toLong))
      ).selectKey((key, domainByteTuple) => domainByteTuple.name)
      .mapValues[java.lang.Long]((key, tuple) => tuple.bytes)
      .groupByKey(Grouped.`with`(Serdes.String(), Serdes.Long()))
      .windowedBy(TimeWindows.ofSizeWithNoGrace(Duration.ofSeconds(30)))
      .reduce((len1, len2) => len1 + len2,
        Materialized.as[String, java.lang.Long, WindowStore[Bytes, Array[Byte]]]("bytes-per-domain")
          .withKeySerde(Serdes.String())
          .withValueSerde(Serdes.Long()))
      .toStream
      .map((windowedKey, value) => {
        val domain = windowedKey.key()
        val start = windowedKey.window().start()
        val end = windowedKey.window().end()
        KeyValue.pair(
          s"$domain@$start",
          HostTraffic(domain, start, end, value).asJson.noSpaces)
      })
      .to(Topics.domainTrafficTopic, Produced.`with`(Serdes.String(), Serdes.String()))
}