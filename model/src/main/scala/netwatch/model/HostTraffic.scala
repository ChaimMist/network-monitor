package netwatch.model

import io.circe.Codec


case class HostTraffic(host: String, windowStart: Long, windowEnd: Long, bytes: Long) derives Codec.AsObject

case class NamedBytes(name: String, bytes: Long)