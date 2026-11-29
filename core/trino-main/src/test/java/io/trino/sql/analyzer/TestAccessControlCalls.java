/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.trino.sql.analyzer;

import com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.sql.analyzer.AccessControlCalls.await;
import static io.trino.sql.analyzer.AccessControlCalls.forEachConcurrently;
import static io.trino.sql.analyzer.AccessControlCalls.start;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TestAccessControlCalls
{
    @Test
    void testRunsAllItemsConcurrently()
            throws Exception
    {
        // all four calls must be in flight at once, otherwise the latch never opens
        CountDownLatch allStarted = new CountDownLatch(4);
        AtomicInteger completed = new AtomicInteger();
        forEachConcurrently(ImmutableList.of(1, 2, 3, 4), _ -> {
            allStarted.countDown();
            try {
                assertThat(allStarted.await(30, TimeUnit.SECONDS)).isTrue();
            }
            catch (InterruptedException e) {
                throw new RuntimeException(e);
            }
            completed.incrementAndGet();
        });
        assertThat(completed.get()).isEqualTo(4);
    }

    @Test
    void testBoundsConcurrency()
    {
        AtomicInteger running = new AtomicInteger();
        AtomicInteger maxRunning = new AtomicInteger();
        List<Integer> items = IntStream.range(0, 200).boxed().collect(toImmutableList());
        forEachConcurrently(items, _ -> {
            maxRunning.accumulateAndGet(running.incrementAndGet(), Math::max);
            try {
                Thread.sleep(2);
            }
            catch (InterruptedException e) {
                throw new RuntimeException(e);
            }
            running.decrementAndGet();
        });
        assertThat(maxRunning.get()).isLessThanOrEqualTo(16);
    }

    @Test
    void testFirstFailureInListOrderIsThrown()
    {
        assertThatThrownBy(() -> forEachConcurrently(ImmutableList.of(1, 2, 3, 4), item -> {
            if (item >= 2) {
                throw new IllegalStateException("failed " + item);
            }
        }))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("failed 2");
    }

    @Test
    void testSingleItemRunsOnCallingThread()
    {
        Thread caller = Thread.currentThread();
        AtomicInteger sameThread = new AtomicInteger();
        forEachConcurrently(ImmutableList.of(1), _ -> sameThread.set(Thread.currentThread() == caller ? 1 : 0));
        assertThat(sameThread.get()).isEqualTo(1);
    }

    @Test
    void testStartAndAwait()
    {
        assertThat(await(start(() -> "value"))).isEqualTo("value");
        assertThatThrownBy(() -> await(start(() -> {
            throw new IllegalArgumentException("boom");
        })))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("boom");
    }
}
