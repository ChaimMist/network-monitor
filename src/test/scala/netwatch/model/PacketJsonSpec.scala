package netwatch.model

import io.circe.jawn.decode
import io.circe.syntax.EncoderOps
import netwatch.capture.SampleData
import org.scalatest.funsuite.AnyFunSuite

class PacketJsonSpec extends AnyFunSuite {


  // ---------- circe decoding and encoding ----------
  
  test("encoded and decode packets and check that they equal") {
    SampleData.packets.foreach(packet =>
      withClue(s"packet: $packet")
      assert(decode[Packet](packet.asJson.noSpaces) == Right(packet))
    )
  }

  test("decode change and encode and check that they don't equal") {
    SampleData.packets.foreach(packet =>
      withClue(s"packet: $packet")
        assert(decode[Packet](packet.asJson.noSpaces.replace("direction", "dir")).isLeft)
    )
  }
}