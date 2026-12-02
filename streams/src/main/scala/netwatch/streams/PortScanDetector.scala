package netwatch.streams

import netwatch.model.PortScanAlert
import org.apache.kafka.streams.processor.api.{Processor, ProcessorContext, Record}
import org.apache.kafka.streams.state.KeyValueStore

import scala.compiletime.uninitialized

class PortScanDetector extends Processor[String, java.lang.Integer, String, PortScanAlert] {

  private var context: ProcessorContext[String, PortScanAlert] = uninitialized
  private var store: KeyValueStore[String, ScanState] = uninitialized

  override def init(context: ProcessorContext[String, PortScanAlert]): Unit = {
    this.context = context
    this.store = context.getStateStore[KeyValueStore[String, ScanState]](PortScanDetector.StoreName)
  }

  override def process(record: Record[String, java.lang.Integer]): Unit = {
    val ip = record.key()
    val port = record.value()
    val timestamp = record.timestamp()

    val notebook = Option(store.get(ip)).getOrElse(ScanState.empty)

    val (newNotebook, shouldAlert) = this.update(notebook, port, timestamp)
    store.put(ip, newNotebook)

    if (shouldAlert) {
      context.forward(record.withValue(PortScanAlert(ip, newNotebook.ports.size, timestamp)))
    }
  }

  def update(state: ScanState, port: Int, now: Long): (ScanState, Boolean) = {
    val withNewPort = state.ports + (port -> now)

    val portsInTimeWindow: Map[Int, Long] = withNewPort.filter((_, timestamp) => now - timestamp <= PortScanDetector.WindowMs)

    val tooManyPorts: Boolean = portsInTimeWindow.size >= PortScanDetector.PortThreshold
    val notAlarmedRecently: Boolean = state.lastAlertAt.forall(alertTime => now - alertTime >= PortScanDetector.CooldownMs)
    val shouldAlert: Boolean = tooManyPorts && notAlarmedRecently

    val newAlertTime = if (shouldAlert) Some(now) else state.lastAlertAt

    (ScanState(portsInTimeWindow, newAlertTime), shouldAlert)
  }

}

object PortScanDetector {
  val StoreName = "port-scan-store"
  private val WindowMs = 60_000
  private val PortThreshold = 20
  private val CooldownMs = 300_000
}