package netwatch.model

import io.circe.Codec

case class Packet(timestamp: Long,
                  direction: Direction,
                  srcIp: String,
                  dstIp: String,
                  length: Int,
                  protocol: Protocol,
                  srcPort: Option[Int],
                  dstPort: Option[Int],
                  dnsQuery: Option[String],
                  dnsAnswers: List[String] = Nil) derives Codec.AsObject {
  def remoteIp: String = direction match {
    case Direction.Inbound | Direction.Unknown => srcIp
    case Direction.Outbound | Direction.Internal => dstIp
  }
}


sealed trait Direction derives Codec.AsObject
object Direction {
  case object Inbound extends Direction
  case object Outbound extends Direction
  case object Internal extends Direction
  case object Unknown extends Direction

}

sealed trait Protocol derives Codec.AsObject
object Protocol {
  case object TCP extends Protocol
  case object UDP extends Protocol
  case object ICMP extends Protocol
  case object DNS extends Protocol
}
