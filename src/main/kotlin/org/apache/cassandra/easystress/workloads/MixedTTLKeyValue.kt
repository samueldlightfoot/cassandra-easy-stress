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
package org.apache.cassandra.easystress.workloads

import com.datastax.oss.driver.api.core.CqlSession
import com.datastax.oss.driver.api.core.cql.PreparedStatement
import org.apache.cassandra.easystress.PartitionKey
import org.apache.cassandra.easystress.StressContext
import org.apache.cassandra.easystress.WorkloadParameter
import org.apache.cassandra.easystress.generators.Field
import org.apache.cassandra.easystress.generators.FieldFactory
import org.apache.cassandra.easystress.generators.FieldGenerator
import org.apache.cassandra.easystress.generators.functions.Random
import java.util.concurrent.ThreadLocalRandom

/**
 * Mixed-TTL KeyValue workload that exercises deathtime-aware compaction
 * classifiers — specifically Cassandra's `min_local_deletion_time` GDT
 * classifier (UCS, `unified_compaction.gdt.classifier`).
 *
 * For a min-deletion-time classifier to differentiate one SSTable from
 * another, each SSTable must be **class-pure**: an SSTable that contains
 * rows from multiple TTL classes has its minLocalDeletionTime dominated
 * by the shortest-TTL row regardless of the other rows. So this workload
 * phases writes temporally — only one TTL class is active for writes at
 * any time, with the active class rotating every `phaseSeconds`. As long
 * as a phase exceeds the memtable flush period, flushes during a phase
 * are class-pure.
 *
 * Reads stay uniform across all classes so p99 measurements reflect the
 * experience for the long-lived data that GDT is meant to protect from
 * churn.
 *
 * Schema is single-table with `gc_grace_seconds = 0` so TTL-expired rows
 * are discarded at the next compaction (instead of waiting the default
 * 10 days), which is needed for the "drop expired class-pure SSTable"
 * benefit to be observable within a short benchmark run.
 *
 * Setting `phaseSeconds = 0` disables phasing — writes pick a TTL class
 * uniformly per op, producing mixed flushes. This is the negative-control
 * configuration: under this mode the min-deletion-time classifier should
 * provide no signal.
 */
class MixedTTLKeyValue : IStressWorkload {
    @WorkloadParameter(
        "Comma-separated TTL classes in seconds. Each value defines one class; the " +
            "active phase writes rows USING TTL <class>. Example: \"300,86400\" for 5min + 1day.",
    )
    var ttlClasses: String = "300,86400"

    @WorkloadParameter(
        "Phase duration in seconds. During each phase only the active class's keys are written; " +
            "must exceed memtable flush period to keep flushes class-pure. " +
            "Set to 0 to disable phasing (writes pick a class uniformly per op — negative control).",
    )
    var phaseSeconds: Int = 300

    lateinit var insert: PreparedStatement
    lateinit var select: PreparedStatement
    lateinit var delete: PreparedStatement

    private lateinit var ttls: IntArray
    private val t0Seconds: Long = System.currentTimeMillis() / 1000L

    override fun prepare(session: CqlSession) {
        ttls = parseTtlClasses(ttlClasses)
        insert = session.prepare("INSERT INTO keyvalue_mixed (key, value) VALUES (?, ?) USING TTL ?")
        select = session.prepare("SELECT * from keyvalue_mixed WHERE key = ?")
        delete = session.prepare("DELETE from keyvalue_mixed WHERE key = ?")
    }

    override fun schema(): List<String> {
        // gc_grace_seconds = 0 lets TTL-expired rows be discarded at the next
        // compaction; without it the default 10-day grace would prevent any
        // expiry benefit from showing up inside a short benchmark.
        val table =
            """
            CREATE TABLE IF NOT EXISTS keyvalue_mixed (
            key text PRIMARY KEY,
            value text
            ) WITH gc_grace_seconds = 0
            """.trimIndent()
        return listOf(table)
    }

    override fun getDefaultReadRate(): Double = 0.5

    override fun getRunner(context: StressContext): IStressRunner {
        val value = context.registry.getGenerator("keyvalue_mixed", "value")
        return object : IStressRunner {
            override fun getNextSelect(partitionKey: PartitionKey): Operation {
                val cls = ThreadLocalRandom.current().nextInt(ttls.size)
                val bound = select.bind().setString(0, composeKey(cls, partitionKey.getText()))
                return Operation.SelectStatement(bound)
            }

            override fun getNextMutation(partitionKey: PartitionKey): Operation {
                val cls = activeWriteClass()
                val bound =
                    insert
                        .bind()
                        .setString(0, composeKey(cls, partitionKey.getText()))
                        .setString(1, value.getText())
                        .setInt(2, ttls[cls])
                return Operation.Mutation(bound)
            }

            override fun getNextDelete(partitionKey: PartitionKey): Operation {
                val cls = activeWriteClass()
                val bound = delete.bind().setString(0, composeKey(cls, partitionKey.getText()))
                return Operation.Deletion(bound)
            }
        }
    }

    override fun getFieldGenerators(): Map<Field, FieldGenerator> {
        val kv = FieldFactory("keyvalue_mixed")
        return mapOf(
            kv.getField("value") to
                Random().apply {
                    min = 100
                    max = 200
                },
        )
    }

    private fun activeWriteClass(): Int {
        if (phaseSeconds <= 0) {
            return ThreadLocalRandom.current().nextInt(ttls.size)
        }
        val nowSeconds = System.currentTimeMillis() / 1000L
        return classForPhase(nowSeconds, t0Seconds, phaseSeconds, ttls.size)
    }

    companion object {
        fun composeKey(cls: Int, inputKey: String): String = "c${cls}_$inputKey"

        fun parseTtlClasses(raw: String): IntArray {
            val parts = raw.split(",").map { it.trim() }.filter { it.isNotEmpty() }
            require(parts.isNotEmpty()) { "ttlClasses must contain at least one TTL value, got: \"$raw\"" }
            val values = parts.map { it.toInt() }
            require(values.all { it > 0 }) { "All TTL class values must be > 0, got: \"$raw\"" }
            return values.toIntArray()
        }

        fun classForPhase(
            nowSeconds: Long,
            t0Seconds: Long,
            phaseSeconds: Int,
            numClasses: Int,
        ): Int {
            require(numClasses > 0) { "numClasses must be > 0" }
            require(phaseSeconds > 0) { "phaseSeconds must be > 0 (call only when phasing is enabled)" }
            val elapsed = (nowSeconds - t0Seconds).coerceAtLeast(0)
            return ((elapsed / phaseSeconds).toInt()).mod(numClasses)
        }
    }
}
