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
package org.apache.cassandra.easystress

import com.datastax.oss.driver.api.core.CqlSessionBuilder
import com.datastax.oss.driver.api.core.config.DriverConfigLoader
import com.datastax.oss.driver.api.core.context.DriverContext
import com.datastax.oss.driver.api.core.session.ProgrammaticArguments
import com.datastax.oss.driver.internal.core.context.DefaultDriverContext
import com.datastax.oss.driver.internal.core.context.DefaultNettyOptions
import com.datastax.oss.driver.internal.core.context.NettyOptions
import io.netty.channel.Channel
import io.netty.channel.ChannelHandlerContext
import io.netty.channel.ChannelOutboundHandlerAdapter
import io.netty.channel.ChannelPromise
import java.io.IOException
import java.net.InetAddress
import java.net.InetSocketAddress
import java.net.Socket
import java.net.SocketAddress
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.ThreadLocalRandom
import java.util.concurrent.atomic.AtomicInteger

/**
 * Picks each connection's source port so a server that places client connections on event loop
 * (source port mod [loops]) puts this process's k-th connection to a node on loop ([offset] + k mod [perNode]) mod
 * [loops], as a shard-aware driver would. Processes with offsets [perNode] apart then give every loop exactly one
 * pool connection. Every connection stays inside its process's block of loops: the control connection, which the
 * driver opens to one node besides its pool, shares a loop this process already serves and carries almost nothing.
 */
class LoopSteering(
    val loops: Int,
    val offset: Int,
    val perNode: Int,
) {
    private class Node {
        val next = AtomicInteger()

        /** Slots whose connection failed or closed, reused first so a reconnect keeps its loop. */
        val free = ConcurrentLinkedQueue<Int>()
    }

    private val nodes = ConcurrentHashMap<InetAddress, Node>()

    /** @return the slot (a loop index) for a new connection to [remote] */
    fun claim(remote: InetSocketAddress): Int {
        val node = nodes.computeIfAbsent(remote.address) { Node() }
        return node.free.poll() ?: Math.floorMod(offset + node.next.getAndIncrement() % perNode, loops)
    }

    fun release(
        remote: InetSocketAddress,
        slot: Int,
    ) {
        nodes[remote.address]?.free?.add(slot)
    }

    /**
     * A free source port in 49152-65535 that is [slot] mod [loops]. Each candidate is probed with a plain bind: a port
     * still in TIME_WAIT from an earlier connection, or bound by another socket, fails it, where it would otherwise
     * fail the connection and leave the pool short (each new stress process draws from the same ports).
     */
    fun port(slot: Int): Int {
        val lowest = (FIRST_PORT - slot + loops - 1) / loops
        val highest = (LAST_PORT - slot) / loops
        var port = 0
        repeat(PROBES) {
            port = ThreadLocalRandom.current().nextInt(lowest, highest + 1) * loops + slot
            if (isFree(port)) return port
        }
        return port
    }

    private fun isFree(port: Int): Boolean =
        try {
            Socket().use {
                it.reuseAddress = false
                it.bind(InetSocketAddress(port))
            }
            true
        } catch (e: IOException) {
            false
        }

    /** Binds the steered source port as the connection is made, when the remote node is known. */
    private inner class Handler : ChannelOutboundHandlerAdapter() {
        override fun connect(
            ctx: ChannelHandlerContext,
            remote: SocketAddress,
            local: SocketAddress?,
            promise: ChannelPromise,
        ) {
            ctx.pipeline().remove(this)
            val address = remote as? InetSocketAddress
            if (address == null || local != null) {
                ctx.connect(remote, local, promise)
                return
            }
            val slot = claim(address)
            promise.addListener { if (!it.isSuccess) release(address, slot) }
            ctx.channel().closeFuture().addListener { release(address, slot) }
            ctx.connect(remote, InetSocketAddress(port(slot)), promise)
        }
    }

    fun sessionBuilder(): CqlSessionBuilder =
        object : CqlSessionBuilder() {
            override fun buildContext(
                configLoader: DriverConfigLoader,
                programmaticArguments: ProgrammaticArguments,
            ): DriverContext =
                object : DefaultDriverContext(configLoader, programmaticArguments) {
                    override fun buildNettyOptions(): NettyOptions =
                        object : DefaultNettyOptions(this) {
                            override fun afterChannelInitialized(channel: Channel) {
                                super.afterChannelInitialized(channel)
                                channel.pipeline().addFirst("loop-steering", Handler())
                            }
                        }
                }
        }

    companion object {
        const val FIRST_PORT = 49152
        const val LAST_PORT = 65535
        const val PROBES = 16
    }
}
