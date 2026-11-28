package netwatch.capture

import org.pcap4j.core.{PcapNetworkInterface, Pcaps}

import java.net.Inet4Address
import scala.jdk.CollectionConverters.*

object NetworkInterfaces {

  def findCaptureInterface: Option[PcapNetworkInterface] =
    Pcaps.findAllDevs().asScala.find(network => filterConditions(network))

  def getMyIps(networkInterface: PcapNetworkInterface): Set[String] =
    networkInterface.getAddresses.asScala.map(address=>address.getAddress.getHostAddress).toSet
  
  private def filterConditions(netWorkInterface:  PcapNetworkInterface): Boolean =
      netWorkInterface.getAddresses.asScala.exists(address => address.getAddress match {
        case ip: Inet4Address =>
          val hostAddress: String = ip.getHostAddress
          !hostAddress.startsWith("169.254.") && !hostAddress.startsWith("127.")
        case _ => false
      })
}