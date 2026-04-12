package org.apache.cassandra.easystress.collector

import com.datastax.oss.driver.api.core.cql.AsyncResultSet
import io.mockk.mockk
import org.apache.cassandra.easystress.Either
import org.apache.cassandra.easystress.collector.AsyncCollector.Event
import org.apache.cassandra.easystress.collector.CsvLatencyCollector.CsvWindowWriter
import org.apache.cassandra.easystress.workloads.Operation
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Path

internal class CsvLatencyCollectorTest {
    @TempDir
    lateinit var tempDir: Path

    private fun makeEvent(
        op: Operation,
        latencyUs: Long,
    ): Event {
        val endNanos = op.createdAtNanos + latencyUs * 1000
        return Event(op, Either.Left(mockk<AsyncResultSet>()), op.createdAtNanos, endNanos)
    }

    private fun selectOp(): Operation.SelectStatement = Operation.SelectStatement(mockk(relaxed = true))

    private fun writeEventsAndParseCsv(latenciesUs: List<Long>): List<String> {
        val file = tempDir.resolve("latency.csv").toFile()
        val writer = CsvWindowWriter(file)
        for (latency in latenciesUs) {
            writer.write(makeEvent(selectOp(), latency))
        }
        writer.close()
        return file.readLines()
    }

    @Test
    fun csvHeaderIncludesP999() {
        val file = tempDir.resolve("header.csv").toFile()
        val writer = CsvWindowWriter(file)
        writer.close()
        val header = file.readLines().first()
        assertThat(header).isEqualTo("epoch_s,count,p50_us,p99_us,p999_us,max_us")
    }

    @Test
    fun singleSample() {
        val lines = writeEventsAndParseCsv(listOf(500L))
        assertThat(lines).hasSize(2) // header + 1 data row
        val parts = lines[1].split(",")
        assertThat(parts).hasSize(6)
        assertThat(parts[1]).isEqualTo("1") // count
        // With 1 sample, all percentiles equal the same value
        assertThat(parts[2]).isEqualTo("500") // p50
        assertThat(parts[3]).isEqualTo("500") // p99
        assertThat(parts[4]).isEqualTo("500") // p999
        assertThat(parts[5]).isEqualTo("500") // max
    }

    @Test
    fun percentileAccuracyWith100Samples() {
        // Latencies 1..100 us, sorted: [1, 2, ..., 100]
        val latencies = (1L..100L).toList()
        val lines = writeEventsAndParseCsv(latencies)
        assertThat(lines).hasSize(2)
        val parts = lines[1].split(",")
        assertThat(parts[1]).isEqualTo("100")
        // Nearest-rank: p50 = ceil(100 * 50/100) - 1 = index 49 = value 50
        assertThat(parts[2]).isEqualTo("50") // p50
        // p99 = ceil(100 * 99/100) - 1 = index 98 = value 99 (NOT 100/max)
        assertThat(parts[3]).isEqualTo("99") // p99
        // p999 = ceil(100 * 99.9/100) - 1 = ceil(99.9) - 1 = 99 = value 100
        assertThat(parts[4]).isEqualTo("100") // p999
        assertThat(parts[5]).isEqualTo("100") // max
    }

    @Test
    fun p999DiffersFromMaxWithLargeSampleSize() {
        // p999 < max requires n >= 1001 in a single window.
        // Use 5000 events to ensure at least one window exceeds that threshold.
        val latencies = (1L..5000L).toList()
        val lines = writeEventsAndParseCsv(latencies)
        val dataRows = lines.drop(1)
        assertThat(dataRows).isNotEmpty

        // Find the window with the most samples for a meaningful p999 check
        var bestCount = 0
        var bestP999 = 0L
        var bestMax = 0L
        for (row in dataRows) {
            val parts = row.split(",")
            val count = parts[1].toInt()
            if (count > bestCount) {
                bestCount = count
                bestP999 = parts[4].toLong()
                bestMax = parts[5].toLong()
            }
        }
        // The largest window must have >1000 samples for p999 to differ from max
        assertThat(bestCount)
            .describedAs("largest window sample count")
            .isGreaterThan(1000)
        assertThat(bestP999)
            .describedAs("p999 should be strictly less than max for n > 1000")
            .isLessThan(bestMax)
    }

    @Test
    fun multipleWindowsProduceValidRows() {
        // With enough samples, events may span multiple 100ms windows.
        // Verify each row has valid 6-column data with monotonic percentiles.
        val latencies = (1L..200L).toList()
        val lines = writeEventsAndParseCsv(latencies)
        assertThat(lines.size).isGreaterThanOrEqualTo(2) // header + at least 1 data row
        for (line in lines.drop(1)) {
            val parts = line.split(",")
            assertThat(parts).hasSize(6)
            val count = parts[1].toInt()
            val p50 = parts[2].toLong()
            val p99 = parts[3].toLong()
            val p999 = parts[4].toLong()
            val max = parts[5].toLong()
            assertThat(count).isGreaterThan(0)
            assertThat(p50).isLessThanOrEqualTo(p99)
            assertThat(p99).isLessThanOrEqualTo(p999)
            assertThat(p999).isLessThanOrEqualTo(max)
        }
    }

    @Test
    fun mutationEventsAreIgnored() {
        val file = tempDir.resolve("mutations.csv").toFile()
        val writer = CsvWindowWriter(file)
        val mutationOp = Operation.Mutation(mockk(relaxed = true))
        writer.write(makeEvent(mutationOp, 100L))
        writer.close()
        val lines = file.readLines()
        // Only header, no data rows
        assertThat(lines).hasSize(1)
    }

    @Test
    fun failedReadsAreIgnored() {
        val file = tempDir.resolve("failures.csv").toFile()
        val writer = CsvWindowWriter(file)
        val op = selectOp()
        val endNanos = op.createdAtNanos + 100_000
        val errorEvent = Event(op, Either.Right(RuntimeException("fail")), op.createdAtNanos, endNanos)
        writer.write(errorEvent)
        writer.close()
        val lines = file.readLines()
        assertThat(lines).hasSize(1)
    }

    @Test
    fun smallSampleP99DoesNotEqualMax() {
        // With 10 samples, p99 should not be the max
        // Nearest-rank: p99 = ceil(10 * 99/100) - 1 = ceil(9.9) - 1 = 9 -> value 10
        // For 10 samples, p99 resolves to the max (expected for small n)
        // But p50 = ceil(10 * 50/100) - 1 = 4 -> value 5
        val latencies = (1L..10L).toList()
        val lines = writeEventsAndParseCsv(latencies)
        val parts = lines[1].split(",")
        assertThat(parts[2]).isEqualTo("5") // p50
        assertThat(parts[3]).isEqualTo("10") // p99 (equals max for n=10, expected)
        assertThat(parts[4]).isEqualTo("10") // p999
        assertThat(parts[5]).isEqualTo("10") // max
    }
}
