package netwatch.model

import io.circe.DecodingFailure
import io.circe.parser.decode
import io.circe.syntax.*
import org.scalatest.funsuite.AnyFunSuite

class PacketJsonSpec extends AnyFunSuite {

  // Each packet covers a different case: every Direction, every Protocol,
  // ports present/absent, DNS query present/absent, dnsAnswers empty/full.
  private val packets = List(
    // plain TCP, no DNS
    Packet(1700000000000L, Direction.Outbound, "192.168.1.100", "140.82.121.4", 1500,
      Protocol.TCP, Some(52244), Some(443), None),

    // DNS query (UDP, outbound)
    Packet(1700000000001L, Direction.Outbound, "192.168.1.100", "1.1.1.1", 74,
      Protocol.UDP, Some(53000), Some(53), Some("example.com")),

    // DNS response with IPv4 and IPv6 answers
    Packet(1700000000002L, Direction.Inbound, "1.1.1.1", "192.168.1.100", 120,
      Protocol.UDP, Some(53), Some(53000), Some("example.com"),
      List("93.184.216.34", "2001:db8:0:0:0:0:0:1")),

    // ICMP: no ports at all
    Packet(1700000000003L, Direction.Inbound, "142.250.75.14", "192.168.1.100", 64,
      Protocol.ICMP, None, None, None),

    // IPv6 traffic, Internal direction
    Packet(1700000000004L, Direction.Internal, "fe80:0:0:0:1:2:3:4", "fe80:0:0:0:5:6:7:8", 90,
      Protocol.UDP, Some(5353), Some(5353), None),

    // Unknown direction (e.g. broadcast)
    Packet(1700000000005L, Direction.Unknown, "10.0.0.7", "239.255.255.250", 200,
      Protocol.UDP, Some(1900), Some(1900), None)
  )

  test("Packet survives a JSON round trip") {
    packets.foreach { packet =>
      withClue(s"packet: $packet") {
        assert(decode[Packet](packet.asJson.noSpaces) == Right(packet))
      }
    }
  }

  test("Packet with a missing required field fails to decode") {
    val broken = packets.head.asJson.noSpaces.replace("\"direction\"", "\"dir\"")
    decode[Packet](broken) match {
      case Left(_: DecodingFailure) => succeed
      case other                    => fail(s"expected a DecodingFailure, got $other")
    }
  }

  test("unknown Protocol value fails to decode") {
    val broken = packets.head.asJson.noSpaces.replace("\"TCP\"", "\"FTP\"")
    assert(decode[Packet](broken).isLeft)
  }

  test("unknown Direction value fails to decode") {
    val broken = packets.head.asJson.noSpaces.replace("\"Outbound\"", "\"Sideways\"")
    assert(decode[Packet](broken).isLeft)
  }

  test("message without dnsAnswers (old format) decodes with Nil") {
    val json =
      """{"timestamp":1,"direction":"Inbound","srcIp":"1.1.1.1","dstIp":"10.0.0.1",
        |"length":60,"protocol":"ICMP","srcPort":null,"dstPort":null,"dnsQuery":null}""".stripMargin
    val decoded = decode[Packet](json)
    assert(decoded.map(_.dnsAnswers) == Right(Nil))
  }
}