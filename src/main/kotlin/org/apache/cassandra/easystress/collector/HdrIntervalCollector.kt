/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.cassandra.easystress.collector

import com.datastax.oss.driver.api.core.cql.AsyncResultSet
import org.HdrHistogram.HistogramLogWriter
import org.HdrHistogram.Recorder
import org.apache.cassandra.easystress.Context
import org.apache.cassandra.easystress.Either
import org.apache.cassandra.easystress.StressContext
import org.apache.cassandra.easystress.workloads.Operation
import java.io.File
import java.io.PrintStream
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicLong

/**
 * Writes one HdrHistogram interval per operation type per second, stamped with absolute (epoch) times, so logs from
 * several load generators can be cut to the same window and merged. Unlike the raw-log collectors this never drops
 * a sample. Latency is measured from the scheduled start (coordinated-omission corrected); failures are counted
 * per interval in a comment line.
 */
class HdrIntervalCollector(
    file: File,
) : Collector {
    private val reads = Recorder(3)
    private val writes = Recorder(3)
    private val readFailures = AtomicLong()
    private val writeFailures = AtomicLong()
    private val out = PrintStream(file)
    private val writer = HistogramLogWriter(out)
    private val ticker =
        Executors.newSingleThreadScheduledExecutor { r ->
            Thread(r, "cassandra-easy-stress hdr interval log").apply { isDaemon = true }
        }

    init {
        writer.outputLogFormatVersion()
        writer.outputStartTime(System.currentTimeMillis())
        writer.outputLegend()
        ticker.scheduleAtFixedRate(this::flush, 1, 1, TimeUnit.SECONDS)
    }

    override fun collect(
        ctx: StressContext,
        op: Operation,
        result: Either<AsyncResultSet, Throwable>,
        startNanos: Long,
        endNanos: Long,
    ) {
        val isWrite = op is Operation.Mutation || op is Operation.DDL
        if (op !is Operation.SelectStatement && !isWrite) return
        if (result is Either.Right) {
            (if (isWrite) writeFailures else readFailures).incrementAndGet()
            return
        }
        (if (isWrite) writes else reads).recordValue(maxOf(0L, endNanos - op.createdAtNanos))
    }

    @Synchronized
    private fun flush() {
        val r = reads.intervalHistogram
        val w = writes.intervalHistogram
        r.tag = "reads"
        w.tag = "writes"
        writer.outputIntervalHistogram(r)
        writer.outputIntervalHistogram(w)
        writer.outputComment("failures ${r.endTimeStamp} reads=${readFailures.getAndSet(0)} writes=${writeFailures.getAndSet(0)}")
        out.flush()
    }

    override fun close(context: Context) {
        ticker.shutdown()
        ticker.awaitTermination(5, TimeUnit.SECONDS)
        flush()
        out.close()
    }
}
