package netwatch.streams

import netwatch.model.Packet
import org.apache.kafka.common.serialization.Serdes
import org.apache.kafka.streams.kstream.{Consumed, GlobalKTable, KStream, KTable, Produced}
import org.apache.kafka.streams.{KeyValue, StreamsBuilder}

import scala.jdk.CollectionConverters.*

object IpDomainsTable {

  def apply(builder: StreamsBuilder): GlobalKTable[String, String] =
    builder.globalTable(Topics.ipDomainTopic, Consumed.`with`(Serdes.String(), Serdes.String()))

  def extract(packetsStream: KStream[String, Packet]): Unit = {
    packetsStream
      .flatMap((_, packet) =>
        packet.dnsQuery match {
          case Some(dns) => packet.dnsAnswers.map(answerIp => KeyValue.pair(answerIp, dns)).asJava
          case None => List.empty[KeyValue[String, String]].asJava
        })
      .to(Topics.ipDomainTopic, Produced.`with`(Serdes.String(), Serdes.String()))
  }
}