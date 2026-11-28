package netwatch.capture

import netwatch.model.Packet
import org.apache.pekko.NotUsed
import org.apache.pekko.stream.scaladsl.Source
import org.pcap4j.core.PcapNetworkInterface.PromiscuousMode
import org.pcap4j.core.{PcapHandle, PcapNetworkInterface}

import scala.concurrent.TimeoutException



object PcapSource {

  def apply(networkInterface: PcapNetworkInterface, myIps: Set[String]): Source[Packet, NotUsed] = {
    Source.unfoldResource[Packet, PcapHandle](
      create = () => networkInterface.openLive(65535, PromiscuousMode.NONPROMISCUOUS, 1000),
      read = handle => Some(nextPacket(handle, myIps)),
      close = handle => handle.close()
    )
  }

    private def nextPacket(handle: PcapHandle, myIps: Set[String]): Packet = {
      var result: Option[Packet] = None

      while (result.isEmpty) {
        try {
          result = PacketDecoder.decode(handle.getNextPacketEx, handle.getTimestamp.getTime, handle.getOriginalLength, myIps)
        } catch {
          case _: TimeoutException =>
        }
      }
      result.get
    }
}