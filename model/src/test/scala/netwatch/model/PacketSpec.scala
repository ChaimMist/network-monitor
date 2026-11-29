package netwatch.model

import org.scalatest.funsuite.AnyFunSuite

class PacketSpec extends AnyFunSuite {

  private def packet(direction: Direction): Packet =
    Packet(
      timestamp = 0L,
      direction = direction,
      srcIp = "1.1.1.1",
      dstIp = "2.2.2.2",
      length = 100,
      protocol = Protocol.TCP,
      srcPort = Some(1111),
      dstPort = Some(2222),
      dnsQuery = None
    )

  test("remoteIp of an inbound packet is the source") {
    assert(packet(Direction.Inbound).remoteIp == "1.1.1.1")
  }

  test("remoteIp of an outbound packet is the destination") {
    assert(packet(Direction.Outbound).remoteIp == "2.2.2.2")
  }

  test("remoteIp of an internal packet is the destination") {
    assert(packet(Direction.Internal).remoteIp == "2.2.2.2")
  }
}
