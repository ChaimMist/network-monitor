package netwatch.model

import io.circe.Codec

case class PortScanAlert(ip: String, portCount: Int, detectedAt: Long) derives Codec.AsObject
