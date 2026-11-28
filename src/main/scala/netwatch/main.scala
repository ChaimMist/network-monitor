package netwatch
import io.circe.syntax.*

import netwatch.analysis.Analysis
import netwatch.capture.{NetworkInterfaces, PcapSource}
import netwatch.model.Packet
import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.actor.Status.Success

import scala.concurrent.duration.DurationInt

@main
def main(): Unit = {
  given system: ActorSystem = ActorSystem("netwatch")
  import system.dispatcher

  NetworkInterfaces.findCaptureInterface match {
    case Some(networkInterface) =>
      val myIps: Set[String] = NetworkInterfaces.getInterfaceIps(networkInterface)
      val source = PcapSource(networkInterface, myIps)
//      val future = source.groupedWithin(1000, 1.seconds).runForeach(seqPacket => printPacketsSummary(seqPacket.toList))
      val future = source.runForeach(packet => println(packet.asJson.noSpaces))
      future.onComplete {
        case scala.util.Failure(error) =>
          println(s"Stream Failed: ${error}")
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
