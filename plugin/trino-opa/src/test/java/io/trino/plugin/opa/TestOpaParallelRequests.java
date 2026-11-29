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
package io.trino.plugin.opa;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.trino.plugin.opa.HttpClientUtils.InstrumentedHttpClient;
import io.trino.plugin.opa.HttpClientUtils.MockResponse;
import io.trino.plugin.opa.HttpClientUtils.RecordingHttpProcessor;
import io.trino.spi.connector.SchemaTableName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.net.MediaType.JSON_UTF_8;
import static com.google.common.util.concurrent.Uninterruptibles.sleepUninterruptibly;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.trino.plugin.opa.TestConstants.OK_RESPONSE;
import static io.trino.plugin.opa.TestConstants.OPA_SERVER_URI;
import static io.trino.plugin.opa.TestConstants.TEST_SECURITY_CONTEXT;
import static io.trino.plugin.opa.TestConstants.simpleOpaConfig;
import static io.trino.plugin.opa.TestHelpers.createOpaAuthorizer;
import static java.util.concurrent.Executors.newFixedThreadPool;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestOpaParallelRequests
{
    private static final int TABLES = 100;
    private static final int COLUMNS_PER_TABLE = 20;

    @Test
    void testFilterColumnsBoundsParallelRequests()
    {
        int maxParallelRequests = 4;
        AtomicInteger inFlight = new AtomicInteger();
        AtomicInteger maxInFlight = new AtomicInteger();
        RecordingHttpProcessor processor = new RecordingHttpProcessor(OPA_SERVER_URI, "POST", JSON_UTF_8.toString(), _ -> {
            maxInFlight.accumulateAndGet(inFlight.incrementAndGet(), Math::max);
            sleepUninterruptibly(1, MILLISECONDS);
            inFlight.decrementAndGet();
            return OK_RESPONSE;
        });
        ExecutorService executor = newFixedThreadPool(32, daemonThreadsNamed("test-opa-http-%s"));
        try {
            InstrumentedHttpClient httpClient = new InstrumentedHttpClient(processor, executor);
            OpaAccessControl authorizer = createOpaAuthorizer(simpleOpaConfig().setMaxParallelRequests(maxParallelRequests), httpClient);

            Map<SchemaTableName, Set<String>> requestedColumns = IntStream.range(0, TABLES).boxed()
                    .collect(toImmutableMap(
                            table -> new SchemaTableName("my_schema", "table_" + table),
                            _ -> IntStream.range(0, COLUMNS_PER_TABLE).mapToObj(column -> "column_" + column).collect(toImmutableSet())));
            Map<SchemaTableName, Set<String>> result = authorizer.filterColumns(TEST_SECURITY_CONTEXT, "my_catalog", requestedColumns);

            assertThat(result).isEqualTo(requestedColumns);
            assertThat(httpClient.getRequests()).hasSize(TABLES * COLUMNS_PER_TABLE);
            assertThat(maxInFlight.get()).isBetween(1, maxParallelRequests);
        }
        finally {
            executor.shutdownNow();
        }
    }

    @Test
    void testFilterTablesBeyondParallelRequestLimit()
    {
        RecordingHttpProcessor processor = new RecordingHttpProcessor(OPA_SERVER_URI, "POST", JSON_UTF_8.toString(), _ -> OK_RESPONSE);
        ExecutorService executor = newFixedThreadPool(8, daemonThreadsNamed("test-opa-http-%s"));
        try {
            InstrumentedHttpClient httpClient = new InstrumentedHttpClient(processor, executor);
            OpaAccessControl authorizer = createOpaAuthorizer(simpleOpaConfig().setMaxParallelRequests(3), httpClient);

            Set<SchemaTableName> tables = IntStream.range(0, TABLES)
                    .mapToObj(table -> new SchemaTableName("my_schema", "table_" + table))
                    .collect(toImmutableSet());
            assertThat(authorizer.filterTables(TEST_SECURITY_CONTEXT, "my_catalog", tables)).isEqualTo(tables);
            assertThat(authorizer.filterTables(TEST_SECURITY_CONTEXT, "my_catalog", ImmutableSet.of())).isEmpty();
            assertThat(authorizer.filterColumns(TEST_SECURITY_CONTEXT, "my_catalog", ImmutableMap.of())).isEmpty();
            assertThat(httpClient.getRequests()).hasSize(TABLES);
        }
        finally {
            executor.shutdownNow();
        }
    }

    @Test
    void testConcurrentCallsShareParallelRequestLimit()
            throws Exception
    {
        int maxParallelRequests = 4;
        AtomicInteger inFlight = new AtomicInteger();
        AtomicInteger maxInFlight = new AtomicInteger();
        RecordingHttpProcessor processor = new RecordingHttpProcessor(OPA_SERVER_URI, "POST", JSON_UTF_8.toString(), _ -> {
            maxInFlight.accumulateAndGet(inFlight.incrementAndGet(), Math::max);
            sleepUninterruptibly(1, MILLISECONDS);
            inFlight.decrementAndGet();
            return OK_RESPONSE;
        });
        ExecutorService executor = newFixedThreadPool(32, daemonThreadsNamed("test-opa-http-%s"));
        ExecutorService callers = newFixedThreadPool(5, daemonThreadsNamed("test-opa-caller-%s"));
        try {
            InstrumentedHttpClient httpClient = new InstrumentedHttpClient(processor, executor);
            OpaAccessControl authorizer = createOpaAuthorizer(simpleOpaConfig().setMaxParallelRequests(maxParallelRequests), httpClient);

            Set<SchemaTableName> tables = IntStream.range(0, TABLES)
                    .mapToObj(table -> new SchemaTableName("my_schema", "table_" + table))
                    .collect(toImmutableSet());
            List<Future<Set<SchemaTableName>>> calls = IntStream.range(0, 5)
                    .mapToObj(_ -> callers.submit(() -> authorizer.filterTables(TEST_SECURITY_CONTEXT, "my_catalog", tables)))
                    .collect(toImmutableList());
            for (Future<Set<SchemaTableName>> call : calls) {
                assertThat(call.get()).isEqualTo(tables);
            }

            assertThat(httpClient.getRequests()).hasSize(5 * TABLES);
            assertThat(maxInFlight.get()).isBetween(1, maxParallelRequests);
        }
        finally {
            callers.shutdownNow();
            executor.shutdownNow();
        }
    }

    @Test
    void testFailureStopsSubmittingRequests()
    {
        AtomicInteger requests = new AtomicInteger();
        RecordingHttpProcessor processor = new RecordingHttpProcessor(OPA_SERVER_URI, "POST", JSON_UTF_8.toString(), _ -> {
            requests.incrementAndGet();
            return new MockResponse("{}", 500);
        });
        ExecutorService executor = newFixedThreadPool(8, daemonThreadsNamed("test-opa-http-%s"));
        try {
            InstrumentedHttpClient httpClient = new InstrumentedHttpClient(processor, executor);
            OpaAccessControl authorizer = createOpaAuthorizer(simpleOpaConfig().setMaxParallelRequests(2), httpClient);

            Set<SchemaTableName> tables = IntStream.range(0, 1000)
                    .mapToObj(table -> new SchemaTableName("my_schema", "table_" + table))
                    .collect(toImmutableSet());
            assertThatThrownBy(() -> authorizer.filterTables(TEST_SECURITY_CONTEXT, "my_catalog", tables))
                    .isInstanceOf(OpaQueryException.OpaServerError.class);
            assertThat(requests.get()).isLessThan(1000);
        }
        finally {
            executor.shutdownNow();
        }
    }

    @Test
    @Timeout(60)
    void testCallWithMoreItemsThanPermitsCompletes()
    {
        // a single permit and a single HTTP thread: every request has to wait for the previous one
        RecordingHttpProcessor processor = new RecordingHttpProcessor(OPA_SERVER_URI, "POST", JSON_UTF_8.toString(), _ -> OK_RESPONSE);
        ExecutorService executor = newFixedThreadPool(1, daemonThreadsNamed("test-opa-http-%s"));
        try {
            InstrumentedHttpClient httpClient = new InstrumentedHttpClient(processor, executor);
            OpaAccessControl authorizer = createOpaAuthorizer(simpleOpaConfig().setMaxParallelRequests(1), httpClient);

            Set<SchemaTableName> tables = IntStream.range(0, TABLES)
                    .mapToObj(table -> new SchemaTableName("my_schema", "table_" + table))
                    .collect(toImmutableSet());
            assertThat(authorizer.filterTables(TEST_SECURITY_CONTEXT, "my_catalog", tables)).isEqualTo(tables);
        }
        finally {
            executor.shutdownNow();
        }
    }

    @Test
    @Timeout(60)
    void testInterruptedCallReleasesPermits()
            throws Exception
    {
        int maxParallelRequests = 2;
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger inFlight = new AtomicInteger();
        RecordingHttpProcessor processor = new RecordingHttpProcessor(OPA_SERVER_URI, "POST", JSON_UTF_8.toString(), _ -> {
            inFlight.incrementAndGet();
            try {
                release.await();
            }
            catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return OK_RESPONSE;
        });
        ExecutorService executor = newFixedThreadPool(8, daemonThreadsNamed("test-opa-http-%s"));
        ExecutorService callers = newFixedThreadPool(1, daemonThreadsNamed("test-opa-caller-%s"));
        try {
            InstrumentedHttpClient httpClient = new InstrumentedHttpClient(processor, executor);
            OpaAccessControl authorizer = createOpaAuthorizer(simpleOpaConfig().setMaxParallelRequests(maxParallelRequests), httpClient);

            Set<SchemaTableName> tables = IntStream.range(0, TABLES)
                    .mapToObj(table -> new SchemaTableName("my_schema", "table_" + table))
                    .collect(toImmutableSet());
            AtomicReference<Thread> caller = new AtomicReference<>();
            Future<Set<SchemaTableName>> call = callers.submit(() -> {
                caller.set(Thread.currentThread());
                return authorizer.filterTables(TEST_SECURITY_CONTEXT, "my_catalog", tables);
            });
            // the call holds all permits and waits for the next one
            while (inFlight.get() < maxParallelRequests) {
                sleepUninterruptibly(1, MILLISECONDS);
            }
            caller.get().interrupt();
            assertThatThrownBy(() -> call.get(30, SECONDS)).hasRootCauseInstanceOf(InterruptedException.class);

            // the requests already sent complete and return their permits, so later calls are not blocked
            release.countDown();
            assertThat(authorizer.filterTables(TEST_SECURITY_CONTEXT, "my_catalog", tables)).isEqualTo(tables);
        }
        finally {
            release.countDown();
            callers.shutdownNow();
            executor.shutdownNow();
        }
    }
}
