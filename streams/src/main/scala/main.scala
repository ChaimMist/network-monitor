import netwatch.models.JsonSerde
import netwatch.streams.*
import org.apache.kafka.common.serialization.Serdes
import org.apache.kafka.streams.errors.StreamsUncaughtExceptionHandler
import org.apache.kafka.streams.state.Stores
import org.apache.kafka.streams.{KafkaStreams, StreamsBuilder, StreamsConfig}

import java.time.ZoneId
import java.time.format.DateTimeFormatter
import java.util.Properties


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

  builder.addStateStore(
    Stores.keyValueStoreBuilder(
      Stores.persistentKeyValueStore(PortScanDetector.StoreName),
      Serdes.String(), JsonSerde[ScanState]
    ).withCachingEnabled()
  )

  HostTrafficPipeline(packetsFromStream)
  DomainTrafficPipeline(packetsFromStream, ipDomainsTable)
  PortScansPipeline(packetsFromStream)

  val streams = new KafkaStreams(builder.build(), props)

  streams.setUncaughtExceptionHandler(error => {
    error.printStackTrace()
    StreamsUncaughtExceptionHandler.StreamThreadExceptionResponse.SHUTDOWN_CLIENT
  })

  streams.start()
  sys.addShutdownHook(streams.close())

}