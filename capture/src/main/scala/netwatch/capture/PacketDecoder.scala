package netwatch.capture

import netwatch.model.{Direction, Protocol, Packet}
import org.pcap4j.packet.{DnsPacket, DnsRDataA, DnsRDataAaaa, IcmpV4CommonPacket, IpV4Packet, IpV6Packet, TcpPacket, UdpPacket, Packet as PacketPcap}

import java.net.Inet4Address
import scala.jdk.CollectionConverters.*

object PacketDecoder {

  def decode(raw: PacketPcap, timestamp: Long, length: Int, myIps: Set[String]): Option[Packet] = {

    val ipv4Addresses: Option[(String, String)] = Option(raw.get(classOf[IpV4Packet]))
      .map(ipv4 => (ipv4.getHeader.getSrcAddr.getHostAddress, ipv4.getHeader.getDstAddr.getHostAddress))
    val ipv6Addresses: Option[(String, String)] = Option(raw.get(classOf[IpV6Packet]))
      .map(ipv4 => (ipv4.getHeader.getSrcAddr.getHostAddress, ipv4.getHeader.getDstAddr.getHostAddress))

    ipv4Addresses.orElse(ipv6Addresses).flatMap((srcIp, destIp) => {
      val tcpLayer = Option(raw.get(classOf[TcpPacket]))
      val udpLayer = Option(raw.get(classOf[UdpPacket]))
      val dnsLayer = Option(raw.get(classOf[DnsPacket]))
      val icmpLayer = Option(raw.get(classOf[IcmpV4CommonPacket]))

      val transportInfo: Option[(Protocol, Option[Int], Option[Int])] = (tcpLayer, udpLayer, icmpLayer) match {
        case (Some(tcpLayer), _, _) => Some((Protocol.TCP, Some(tcpLayer.getHeader.getSrcPort.valueAsInt()), Some(tcpLayer.getHeader.getDstPort.valueAsInt())))
        case (_, Some(udpLayer), _) => Some((Protocol.UDP, Some(udpLayer.getHeader.getSrcPort.valueAsInt()), Some(udpLayer.getHeader.getDstPort.valueAsInt())))
        case (_, _, Some(icmpLayer)) => Some((Protocol.ICMP, None, None))
        case _ => None
      }

      val dnsPacket = Option(raw.get(classOf[DnsPacket]))

      val dnsQuery = dnsPacket.flatMap(packet => packet.getHeader.getQuestions.asScala.headOption)
        .map(question => question.getQName.getName)

      val dnsAnswers: List[String] = dnsPacket.map(packet => packet.getHeader.getAnswers.asScala.toList)
        .getOrElse(Nil)
        .flatMap(dns => dns.getRData match {
          case a: DnsRDataA => Some(a.getAddress.getHostAddress)
          case a: DnsRDataAaaa => Some(a.getAddress.getHostAddress)
          case _ => None
        })

      val isSrcMine = myIps.contains(srcIp)
      val isDestMine = myIps.contains(destIp)
      
      val direction = (isSrcMine, isDestMine) match {
        case (true, false) => Direction.Outbound
        case (false, true) => Direction.Inbound
        case (true, true) => Direction.Internal
        case (false, false) => Direction.Unknown
      }

      transportInfo.map((protocol, srcPort, destPort) =>
        Packet(
          timestamp = timestamp,
          direction = direction,
          srcIp = srcIp,
          dstIp = destIp,
          length = length,
          protocol = protocol,
          srcPort = srcPort,
          dstPort = destPort,
          dnsQuery = dnsQuery,
          dnsAnswers = dnsAnswers,
        ))
    })
  }
}
