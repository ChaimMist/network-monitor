package netwatch.capture

import org.pcap4j.core.{PcapNetworkInterface, Pcaps}

import java.net.DatagramSocket
import scala.jdk.CollectionConverters.*
import scala.util.Using

object NetworkInterfaces {

  def findCaptureInterface: Option[PcapNetworkInterface] = {
    internetIp.flatMap(ip =>
      Pcaps.findAllDevs().asScala.find(interface => getInterfaceIps(interface).contains(ip))
    )
  }

  def getInterfaceIps(networkInterface: PcapNetworkInterface): Set[String] =
    networkInterface.getAddresses.asScala.map(address => address.getAddress.getHostAddress).toSet

  private def internetIp: Option[String] = {
    Using(new DatagramSocket()) {
      socket =>
        socket.connect(java.net.InetAddress.getByName("8.8.8.8"), 53)
        socket.getLocalAddress.getHostAddress
    }.toOption.filter(ip => ip != "0.0.0.0")
  }
}