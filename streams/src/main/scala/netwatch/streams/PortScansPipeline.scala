package netwatch.streams

import io.circe.Codec
import netwatch.model.{Direction, Packet, PortScanAlert}
import org.apache.kafka.streams.kstream.KStream
import org.apache.kafka.streams.processor.api.ProcessorSupplier
import io.circe.syntax.*


object PortScansPipeline {
  
  private val processorSupplier: ProcessorSupplier[String, java.lang.Integer, String, PortScanAlert] =
    () => new PortScanDetector()

  def apply(packetsStream: KStream[String, Packet]): Unit = {
    packetsStream
      .filter((_, packet) => packet.direction == Direction.Inbound && packet.dstPort.isDefined)
      .mapValues[java.lang.Integer]((_, packet) => packet.dstPort.get)
      .process[String, PortScanAlert](processorSupplier, PortScanDetector.StoreName)
      .peek((_, portScanAlert) => println(s"$portScanAlert"))
      .mapValues(portScanAlert => portScanAlert.asJson.noSpaces)
      .to(Topics.scanPortAlert)
  }
}


object ScanState {
  val empty: ScanState = ScanState(Map.empty, None)
}

case class ScanState(ports: Map[Int, Long], lastAlertAt: Option[Long]) derives Codec.AsObject 
