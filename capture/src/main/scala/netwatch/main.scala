package netwatch

import io.circe.syntax.*
import netwatch.analysis.Analysis
import netwatch.capture.{NetworkInterfaces, PcapSource}
import netwatch.model.Packet
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.serialization.StringSerializer
import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.kafka.ProducerSettings
import org.apache.pekko.kafka.scaladsl.Producer

@main
def captureMain(): Unit = {
  given system: ActorSystem = ActorSystem("netwatch")
  import system.dispatcher
  
  NetworkInterfaces.findCaptureInterface match {
    case Some(networkInterface) =>
      val myIps: Set[String] = NetworkInterfaces.getInterfaceIps(networkInterface)
      val source = PcapSource(networkInterface, myIps)
      val producerSettings: ProducerSettings[String, String] = ProducerSettings(system, new StringSerializer, new StringSerializer)
        .withBootstrapServers("localhost:9092")

      val future = source.map(packet => new ProducerRecord[String, String]("network-packets", null, packet.timestamp, packet.remoteIp, packet.asJson.noSpaces))
        .runWith(Producer.plainSink(producerSettings))

      future.onComplete {
        case scala.util.Failure(error) =>
          println(s"Stream Failed: $error")
          error.printStackTrace()
          system.terminate()
        case scala.util.Success(_) =>
          println("Stream finished")
          system.terminate();
      }
    case None =>
      println("No interface with IPv4 found")
      system.terminate()
  }
}

private def printPacketsSummary(packets: List[Packet]): Unit =
  println("----------------START SUMMARY----------------------")
  println(s"Current Time: ${System.currentTimeMillis() / 1000}")
  println(s"Total packets streamed: ${packets.size}")
  println(s"packets Inbound length: ${Analysis.totalBytesIn(packets)} bytes")
  println(s"packets Outbound length: ${Analysis.totalBytesOut(packets)} bytes")
  println(s"Top 3 Bytes per remote host: ${Analysis.topNHosts(packets, 3)}")
  println(s"Suspected scanner hosts with threshold 3: ${Analysis.suspectedScanners(packets, 3)}")
  println("----------------END SUMMARY----------------------\n\n")
