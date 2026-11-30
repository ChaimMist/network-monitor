import io.circe.parser.decode
import io.circe.syntax.*
import netwatch.model.{HostTraffic, NamedBytes, Packet}
import netwatch.streams.{DomainTrafficPipeline, HostTrafficPipeline, IpDomainsTable, PacketsStream}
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
  val timeFormatter = DateTimeFormatter.ofPattern("HH:mm").withZone(ZoneId.systemDefault())

  props.put(StreamsConfig.APPLICATION_ID_CONFIG, "netwatch-streams")
  props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092")
  props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass)
  props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass)
  props.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, 1000)

  val builder = new StreamsBuilder()
  val packetsFromStream = PacketsStream(builder)

  IpDomainsTable.extract(packetsFromStream)
  val ipDomainsTable = IpDomainsTable(builder)

  HostTrafficPipeline(packetsFromStream)
  DomainTrafficPipeline(packetsFromStream, ipDomainsTable)

  val streams = new KafkaStreams(builder.build(), props)

  streams.setUncaughtExceptionHandler(error => {
    println(s"Stream thread crashed: $error")
    StreamsUncaughtExceptionHandler.StreamThreadExceptionResponse.SHUTDOWN_CLIENT
  })

  streams.start()
  sys.addShutdownHook(streams.close())

}