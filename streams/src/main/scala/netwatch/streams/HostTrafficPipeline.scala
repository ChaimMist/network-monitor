package netwatch.streams

import io.circe.syntax.EncoderOps
import netwatch.model.{HostTraffic, Packet}
import org.apache.kafka.common.serialization.Serdes
import org.apache.kafka.common.utils.Bytes
import org.apache.kafka.streams.KeyValue
import org.apache.kafka.streams.kstream.{KStream, Materialized, Produced, TimeWindows}
import org.apache.kafka.streams.state.WindowStore

import java.time.Duration

object HostTrafficPipeline {

  def apply(packetsStream: KStream[String, Packet]): Unit =
    packetsStream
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
      .to(Topics.hostTrafficTopic, Produced.`with`(Serdes.String(), Serdes.String()))
}
