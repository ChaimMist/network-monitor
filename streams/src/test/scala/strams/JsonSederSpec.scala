package strams

import netwatch.models.JsonSerde
import org.scalatest.funsuite.AnyFunSuite
import netwatch.streams.ScanState

class JsonSederSpec extends AnyFunSuite {

  test("ScanState survives a serde round trip") {
    val serde = JsonSerde[ScanState]
    val state = ScanState(Map(22 -> 1000L, 80 -> 2000L), Some(5000L))
    val bytes = serde.serializer().serialize("topic", state)
    assert(serde.deserializer().deserialize("topic", bytes) == state)
  }

  test("null stays null") {
    val serde = JsonSerde[ScanState]
    assert(serde.serializer().serialize("topic", null) == null)
    assert(serde.deserializer().deserialize("topic", null) == null)
  }
}