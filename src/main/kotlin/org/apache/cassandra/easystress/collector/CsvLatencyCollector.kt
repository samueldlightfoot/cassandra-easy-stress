package org.apache.cassandra.easystress.collector

import com.datastax.oss.driver.api.core.cql.AsyncResultSet
import org.apache.cassandra.easystress.Context
import org.apache.cassandra.easystress.Either
import org.apache.cassandra.easystress.StressContext
import org.apache.cassandra.easystress.workloads.Operation
import java.io.BufferedWriter
import java.io.File
import java.io.FileWriter

/**
 * Collects read latencies into 100ms time windows and writes aggregated CSV output.
 *
 * Each row contains the window start epoch, sample count, p50, p99, and max latency
 * in microseconds. Uses coordinated-omission-corrected request-time latency
 * (endNanos - createdAtNanos), matching HDR histogram semantics.
 */
class CsvLatencyCollector(
    file: File,
) : AsyncCollector(file) {
    override fun createWriter(fileOrDirectory: File): Writer = CsvWindowWriter(fileOrDirectory)

    class CsvWindowWriter(file: File) : Writer {
        private val writer = BufferedWriter(FileWriter(file))
        private var windowStartMs = 0L
        private var latencies = ArrayList<Long>(2000)

        init {
            writer.write("epoch_s,count,p50_us,p99_us,max_us")
            writer.newLine()
        }

        override fun write(event: Event) {
            // Only record successful reads
            if (event.op !is Operation.SelectStatement) return
            if (event.result is Either.Right) return

            val createdMs = event.op.createdAtMillis
            val windowMs = createdMs - (createdMs % 100)

            // First event: initialize window
            if (windowStartMs == 0L) {
                windowStartMs = windowMs
            }

            // If this event belongs to a new window, flush the current one
            if (windowMs > windowStartMs) {
                flush()
                windowStartMs = windowMs
            }

            // CO-corrected request-time latency in microseconds
            val latencyUs = (event.endNanos - event.op.createdAtNanos) / 1000
            latencies.add(latencyUs)
        }

        private fun flush() {
            if (latencies.isEmpty()) return

            latencies.sort()
            val n = latencies.size
            val p50 = latencies[percentileIndex(n, 50)]
            val p99 = latencies[percentileIndex(n, 99)]
            val max = latencies[n - 1]

            val epochS = String.format("%.3f", windowStartMs / 1000.0)
            writer.write("$epochS,$n,$p50,$p99,$max")
            writer.newLine()

            latencies.clear()
        }

        private fun percentileIndex(n: Int, pct: Int): Int {
            val idx = (n.toLong() * pct / 100).toInt()
            return if (idx >= n) n - 1 else idx
        }

        override fun close() {
            flush()
            writer.close()
        }
    }
}
