package netwatch.capture

import io.circe
import io.circe.parser.decode as decodeJson
import io.circe.syntax.*
import netwatch.model.{Direction, Packet, Protocol}
import org.pcap4j.packet.{EthernetPacket, Packet as PacketPcap}
import org.scalatest.funsuite.AnyFunSuite

/**
 * Tests for PacketDecoder, using real packet bytes.
 *
 * The packets were generated with Scapy (a Python packet-building tool) and use made-up test addresses:
 *   10.0.0.5        = "my" machine
 *   10.0.0.1        = the router / DNS server
 *   93.184.215.14   = a web server
 *   2001:db8::1     = a documentation-only IPv6 address
 * No real traffic is included.
 */
class PacketDecoderSpec extends AnyFunSuite {

  private val me        = "10.0.0.5"
  private val router    = "10.0.0.1"
  private val webServer = "93.184.215.14"
  private val myIps     = Set(me)
  private val timestamp = 1_700_000_000_000L

  // ---------- helpers ----------

  /** Turns a hex string like "0a0b" into bytes, then lets pcap4j parse it like a captured packet. */
  private def parse(hex: String): PacketPcap = {
    val bytes = hex.grouped(2).map(pair => Integer.parseInt(pair, 16).toByte).toArray
    EthernetPacket.newPacket(bytes, 0, bytes.length)
  }

  private def decode(hex: String, ips: Set[String] = myIps, originalLength: Int = 100): Option[Packet] =
    PacketDecoder.decode(parse(hex), timestamp, originalLength, ips)

  // ---------- test packets ----------

  // 10.0.0.5:50000 -> 93.184.215.14:443, TCP with PSH+ACK and 20 bytes of data
  private val tcpOutbound =
    "02000000000102000000000508004500003c0001000040063bf00a0000055db8d70ec35001bb000000000000000050182000d72c00007878787878787878787878787878787878787878"

  // 10.0.0.5 -> 93.184.215.14, ICMP echo request (ping)
  private val icmpEcho =
    "02000000000102000000000508004500003c0001000040013bf50a0000055db8d70e080001790000000070696e6770696e6770696e6770696e6770696e6770696e6770696e6770696e67"

  // 10.0.0.5:53000 -> 10.0.0.1:53, DNS question "example.com" (A)
  private val dnsQuery =
    "02000000000102000000000508004500003900010000401166ae0a0000050a000001cf08003500254cf2000101000001000000000000076578616d706c6503636f6d0000010001"

  // 10.0.0.1:53 -> 10.0.0.5:53000, DNS answer: example.com -> 93.184.215.14 (A) and 2001:db8::1 (AAAA)
  private val dnsResponse =
    "02000000000502000000000108004500007b000100004011666c0a0000010a0000050035cf0800673a7b000181800001000200000000076578616d706c6503636f6d0000010001076578616d706c6503636f6d00000100010000003c00045db8d70e076578616d706c6503636f6d00001c00010000003c001020010db8000000000000000000000001"

  // DNS answer with an HTTPS record (type 65, unknown to pcap4j) plus one A record
  private val dnsResponseWithUnknownRecord =
    "02000000000502000000000108004500006e00010000401166790a0000010a0000050035cf09005a7cdf000281800001000200000000076578616d706c6503636f6d0000410001076578616d706c6503636f6d00004100010000003c0003000100076578616d706c6503636f6d00000100010000003c00045db8d70e"

  // fe80::5:53002 -> fe80::1:53, DNS question "example.com" (AAAA) over IPv6
  private val ipv6DnsQuery =
    "02000000000102000000000586dd6000000000251140fe800000000000000000000000000005fe800000000000000000000000000001cf0a0035002548ec000301000001000000000000076578616d706c6503636f6d00001c0001"

  // ARP request "who has 10.0.0.1?" (not an IP packet)
  private val arp =
    "ffffffffffff020000000005080600010800060400010200000000050a0000050000000000000a000001"

  // ---------- basic decoding ----------

  test("decodes an outbound TCP packet into all fields") {
    assert(
      decode(tcpOutbound).contains(Packet(
        timestamp = timestamp,
        direction = Direction.Outbound,
        srcIp = me,
        dstIp = webServer,
        length = 100,
        protocol = Protocol.TCP,
        srcPort = Some(50000),
        dstPort = Some(443),
        dnsQuery = None
      ))
    )
  }

  test("decodes ICMP with no ports") {
    val packet = decode(icmpEcho).get
    assert(packet.protocol == Protocol.ICMP)
    assert(packet.srcPort.isEmpty && packet.dstPort.isEmpty)
  }

  test("returns None for packets that are not IP, such as ARP") {
    assert(decode(arp).isEmpty)
  }

  // ---------- direction ----------

  test("direction is Inbound when the destination is one of my IPs") {
    assert(decode(tcpOutbound, ips = Set(webServer)).map(_.direction).contains(Direction.Inbound))
  }

  test("direction is Unknown when neither side is one of my IPs") {
    assert(decode(tcpOutbound, ips = Set("192.168.99.99")).map(_.direction).contains(Direction.Unknown))
  }

  // ---------- metadata from the capture driver (regression: the 256-byte bug) ----------

  test("length comes from the original length, not the captured bytes") {
    assert(decode(tcpOutbound, originalLength = 1500).map(_.length).contains(1500))
  }

  test("the timestamp is passed through unchanged") {
    assert(decode(tcpOutbound).map(_.timestamp).contains(timestamp))
  }

  // ---------- DNS ----------

  test("reads the question name from a DNS query") {
    val packet = decode(dnsQuery).get
    assert(packet.dnsQuery.contains("example.com"))
    assert(packet.dnsAnswers.isEmpty)
    assert(packet.protocol == Protocol.UDP)
    assert(packet.dstPort.contains(53))
  }

  test("reads both A and AAAA addresses from a DNS response") {
    val packet = decode(dnsResponse).get
    assert(packet.direction == Direction.Inbound)
    assert(packet.dnsQuery.contains("example.com"))
    assert(packet.dnsAnswers == List(webServer, "2001:db8:0:0:0:0:0:1"))
  }

  test("ignores unknown DNS record types instead of crashing (regression: MatchError)") {
    // decode must not throw; ScalaTest fails the test automatically if it does
    val packet = decode(dnsResponseWithUnknownRecord).get
    assert(packet.dnsAnswers == List(webServer))
  }

  // ---------- IPv6 (regression: DNS over the router's IPv6 address was invisible) ----------

  test("decodes IPv6 packets") {
    val myIpv6 = "fe80:0:0:0:0:0:0:5"
    val packet = decode(ipv6DnsQuery, ips = Set(myIpv6)).get
    assert(packet.srcIp == myIpv6)
    assert(packet.dstIp == "fe80:0:0:0:0:0:0:1")
    assert(packet.direction == Direction.Outbound)
    assert(packet.dnsQuery.contains("example.com"))
  }
}
