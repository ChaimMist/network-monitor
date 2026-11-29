package netwatch.model

import io.circe.derivation.{Configuration, ConfiguredCodec}
import io.circe.{Decoder, Encoder}

object Packet {
  given Configuration = Configuration.default.withDefaults
}

case class Packet(timestamp: Long,
                  direction: Direction,
                  srcIp: String,
                  dstIp: String,
                  length: Int,
                  protocol: Protocol,
                  srcPort: Option[Int],
                  dstPort: Option[Int],
                  dnsQuery: Option[String],
                  dnsAnswers: List[String] = Nil) derives ConfiguredCodec {
  def remoteIp: String = direction match {
    case Direction.Inbound | Direction.Unknown => srcIp
    case Direction.Outbound | Direction.Internal => dstIp
  }
}


sealed trait Direction
object Direction {
  case object Inbound extends Direction
  case object Outbound extends Direction
  case object Internal extends Direction
  case object Unknown extends Direction

  given Encoder[Direction] = Encoder[String].contramap(direction => direction.toString)
  given Decoder[Direction] = Decoder[String].emap {
    case "Inbound" => Right(Direction.Inbound)
    case "Outbound" => Right(Direction.Outbound)
    case "Internal" => Right(Direction.Internal)
    case "Unknown" => Right(Direction.Unknown)
    case other => Left(s"Unknown Direction $other")
  }
}

sealed trait Protocol
object Protocol {
  case object TCP extends Protocol
  case object UDP extends Protocol
  case object ICMP extends Protocol

  given Encoder[Protocol] = Encoder[String].contramap(protocol => protocol.toString)
  given Decoder[Protocol] = Decoder[String].emap {
    case "TCP" => Right(Protocol.TCP)
    case "UDP" => Right(Protocol.UDP)
    case "ICMP" => Right(Protocol.ICMP)
    case other => Left(s"Unknown Protocol: $other")
  }
}
