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

import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatIllegalArgumentException
import org.junit.jupiter.api.Test

internal class MixedTTLKeyValueTest {
    @Test
    fun parsesValidTtlList() {
        assertThat(MixedTTLKeyValue.parseTtlClasses("300,86400")).containsExactly(300, 86400)
    }

    @Test
    fun ignoresSurroundingWhitespace() {
        assertThat(MixedTTLKeyValue.parseTtlClasses(" 300 , 86400 ")).containsExactly(300, 86400)
    }

    @Test
    fun ignoresTrailingEmptyEntries() {
        assertThat(MixedTTLKeyValue.parseTtlClasses("300,,86400,")).containsExactly(300, 86400)
    }

    @Test
    fun singleClassIsValid() {
        assertThat(MixedTTLKeyValue.parseTtlClasses("300")).containsExactly(300)
    }

    @Test
    fun rejectsEmptyList() {
        assertThatIllegalArgumentException().isThrownBy {
            MixedTTLKeyValue.parseTtlClasses("")
        }
    }

    @Test
    fun rejectsZero() {
        assertThatIllegalArgumentException().isThrownBy {
            MixedTTLKeyValue.parseTtlClasses("0,300")
        }
    }

    @Test
    fun rejectsNegative() {
        assertThatIllegalArgumentException().isThrownBy {
            MixedTTLKeyValue.parseTtlClasses("-1,300")
        }
    }

    @Test
    fun phaseAdvancesOverTime() {
        // 5-minute phases, 2 classes: 0..299 → class 0, 300..599 → class 1, 600..899 → class 0, ...
        assertThat(MixedTTLKeyValue.classForPhase(0,    0, 300, 2)).isEqualTo(0)
        assertThat(MixedTTLKeyValue.classForPhase(299,  0, 300, 2)).isEqualTo(0)
        assertThat(MixedTTLKeyValue.classForPhase(300,  0, 300, 2)).isEqualTo(1)
        assertThat(MixedTTLKeyValue.classForPhase(599,  0, 300, 2)).isEqualTo(1)
        assertThat(MixedTTLKeyValue.classForPhase(600,  0, 300, 2)).isEqualTo(0)
        assertThat(MixedTTLKeyValue.classForPhase(900,  0, 300, 2)).isEqualTo(1)
    }

    @Test
    fun phaseClampsToZeroBeforeT0() {
        // Clock skew safety: now < t0 must not blow up or yield negative class.
        assertThat(MixedTTLKeyValue.classForPhase(50, 100, 300, 3)).isEqualTo(0)
    }

    @Test
    fun phaseRejectsInvalidConfig() {
        assertThatIllegalArgumentException().isThrownBy {
            MixedTTLKeyValue.classForPhase(0, 0, 0, 2)
        }
        assertThatIllegalArgumentException().isThrownBy {
            MixedTTLKeyValue.classForPhase(0, 0, 300, 0)
        }
    }

    @Test
    fun composeKeyPrefixesByClass() {
        assertThat(MixedTTLKeyValue.composeKey(0, "test123")).isEqualTo("c0_test123")
        assertThat(MixedTTLKeyValue.composeKey(7, "x")).isEqualTo("c7_x")
    }
}
