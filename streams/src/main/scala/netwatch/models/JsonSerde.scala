package netwatch.models

import io.circe.parser.decode
import io.circe.syntax.*
import io.circe.{Decoder, Encoder}
import org.apache.kafka.common.errors.SerializationException
import org.apache.kafka.common.serialization.{Deserializer, Serde, Serdes, Serializer}

import java.nio.charset.StandardCharsets

object JsonSerde {

  def apply[T: {Encoder, Decoder}]: Serde[T] = {

    val serializer: Serializer[T] = (_, value) =>
      if (value == null) null
      else value.asJson.noSpaces.getBytes(StandardCharsets.UTF_8)

    val deserializer: Deserializer[T] = (_, bytes) =>
      if (bytes == null) null.asInstanceOf[T]
      else decode[T](new String(bytes, StandardCharsets.UTF_8)) match {
        case Right(value) => value
        case Left(error)  => throw new SerializationException(s"Cannot decode: $error")
      }

    Serdes.serdeFrom(serializer, deserializer)
  }
}