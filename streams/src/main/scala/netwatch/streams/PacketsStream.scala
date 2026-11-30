package netwatch.streams

import io.circe.parser.decode
import netwatch.model.Packet
import org.apache.kafka.streams.StreamsBuilder
import org.apache.kafka.streams.kstream.KStream

import scala.jdk.CollectionConverters.*

object PacketsStream {
  def apply(builder: StreamsBuilder): KStream[String, Packet] = {
    builder.stream[String, String](Topics.networkPacketsTopic)
      .flatMapValues((key, packetJson) =>
        decode[Packet](packetJson) match {
          case Right(packet) => List(packet).asJava
          case Left(error) =>
            println(s"Unrecognized object sent $error")
            List.empty[Packet].asJava
        })
  }
}