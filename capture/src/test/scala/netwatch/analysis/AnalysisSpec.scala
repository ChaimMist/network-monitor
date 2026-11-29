package netwatch.analysis

import netwatch.model.{Direction, Packet, Protocol}
import netwatch.simulation.SampleData
import org.scalatest.funsuite.AnyFunSuite

class AnalysisSpec extends AnyFunSuite {

  private val packets = SampleData.packets
  private val attacker = "203.0.113.66"

  // A tiny packet builder for focused tests that don't depend on SampleData.
  private def packet(direction: Direction, src: String, dst: String, length: Int, dstPort: Option[Int] = Some(443)): Packet =
    Packet(
      timestamp = 0L,
      direction = direction,
      srcIp = src,
      dstIp = dst,
      length = length,
      protocol = Protocol.TCP,
      srcPort = Some(50000),
      dstPort = dstPort,
      dnsQuery = None
    )

  // ---------- totalBytesIn / totalBytesOut ----------

  test("totalBytesIn sums the lengths of inbound packets") {
    assert(Analysis.totalBytesIn(packets) == 3325)
  }

  test("totalBytesOut sums the lengths of outbound packets") {
    assert(Analysis.totalBytesOut(packets) == 2244)
  }

  test("totals of no packets are 0") {
    assert(Analysis.totalBytesIn(Nil) == 0)
    assert(Analysis.totalBytesOut(Nil) == 0)
  }

  test("internal packets count as neither inbound nor outbound") {
    val internalOnly = List(packet(Direction.Internal, "10.0.0.1", "10.0.0.1", 500))
    assert(Analysis.totalBytesIn(internalOnly) == 0)
    assert(Analysis.totalBytesOut(internalOnly) == 0)
  }

  // ---------- bytesPerHost ----------

  test("bytesPerHost adds inbound and outbound bytes for the same remote host") {
    assert(Analysis.bytesPerHost(packets)("140.82.121.4") == 3172)
  }

  test("bytesPerHost groups by the remote side, not the source") {
    val traffic = List(
      packet(Direction.Outbound, "10.0.0.1", "8.8.8.8", 100),
      packet(Direction.Inbound, "8.8.8.8", "10.0.0.1", 900)
    )
    assert(Analysis.bytesPerHost(traffic) == Map("8.8.8.8" -> 1000L))
  }

  test("bytesPerHost of no packets is empty") {
    assert(Analysis.bytesPerHost(Nil).isEmpty)
  }

  // ---------- topNHosts ----------

  test("topNHosts returns the biggest hosts, biggest first") {
    assert(
      Analysis.topNHosts(packets, 3) == List(
        "140.82.121.4"  -> 3172L,
        "123.250.75.14" -> 1234L,
        "142.250.75.14" -> 503L
      )
    )
  }

  test("topNHosts returns every host when asked for more hosts than exist") {
    assert(Analysis.topNHosts(packets, 100).size == Analysis.bytesPerHost(packets).size)
  }

  test("topNHosts with 0 returns nothing") {
    assert(Analysis.topNHosts(packets, 0).isEmpty)
  }

  // ---------- packetsByProtocol ----------

  test("packetsByProtocol counts packets per protocol") {
    assert(
      Analysis.packetsByProtocol(packets) == Map(
        Protocol.TCP  -> 16,
        Protocol.UDP  -> 4,
        Protocol.ICMP -> 2
      )
    )
  }

  // ---------- portsPerHost ----------

  test("portsPerHost lists every distinct port the attacker probed") {
    assert(Analysis.portsPerHost(packets)(attacker) == Set(22, 23, 80, 443, 3389, 8080))
  }

  test("portsPerHost removes duplicate ports") {
    // 140.82.121.4 sends two inbound packets, both to port 8080
    assert(Analysis.portsPerHost(packets)("140.82.121.4") == Set(8080))
  }

  test("portsPerHost ignores outbound traffic") {
    // 1.1.1.1 (the DNS server) only appears in outbound packets
    assert(!Analysis.portsPerHost(packets).contains("1.1.1.1"))
  }

  // ---------- suspectedScanners ----------

  test("suspectedScanners finds only the attacker at threshold 5") {
    assert(Analysis.suspectedScanners(packets, 5).keySet == Set(attacker))
  }

  test("suspectedScanners includes a host exactly at the threshold") {
    // the attacker probed exactly 6 ports
    assert(Analysis.suspectedScanners(packets, 6).keySet == Set(attacker))
  }

  test("suspectedScanners excludes a host one below the threshold") {
    assert(Analysis.suspectedScanners(packets, 7).isEmpty)
  }

  test("suspectedScanners with threshold 1 flags every host that sent inbound traffic") {
    assert(
      Analysis.suspectedScanners(packets, 1).keySet ==
        Set(attacker, "140.82.121.4", "123.250.75.14", "142.250.75.14")
    )
  }
}