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

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.function.Consumer;
import java.util.function.Supplier;

import static java.util.Objects.requireNonNull;

/**
 * Runs independent access control calls of one statement concurrently. System access control
 * implementations that call a remote service (for example OPA) pay one round trip per call,
 * and the analyzer makes such calls for every table reference of a statement.
 */
final class AccessControlCalls
{
    private static final int MAX_CONCURRENT_CALLS = 16;
    private static final ExecutorService EXECUTOR = Executors.newThreadPerTaskExecutor(
            Thread.ofVirtual().name("access-control-call-", 0).factory());

    private AccessControlCalls() {}

    /**
     * Runs the action for every item and waits for all of them. At most {@link #MAX_CONCURRENT_CALLS}
     * actions run at a time. If actions fail, the failure of the first failing item (in list order) is thrown.
     */
    static <T> void forEachConcurrently(List<T> items, Consumer<T> action)
    {
        requireNonNull(items, "items is null");
        requireNonNull(action, "action is null");
        if (items.size() <= 1) {
            items.forEach(action);
            return;
        }
        Semaphore permits = new Semaphore(MAX_CONCURRENT_CALLS);
        List<CompletableFuture<Void>> futures = new ArrayList<>(items.size());
        for (T item : items) {
            futures.add(CompletableFuture.runAsync(() -> {
                permits.acquireUninterruptibly();
                try {
                    action.accept(item);
                }
                finally {
                    permits.release();
                }
            }, EXECUTOR));
        }
        awaitAll(futures);
    }

    /**
     * Starts the call on another thread. Use {@link #await} to get the result.
     */
    static <T> CompletableFuture<T> start(Supplier<T> call)
    {
        return CompletableFuture.supplyAsync(requireNonNull(call, "call is null"), EXECUTOR);
    }

    static <T> T await(CompletableFuture<T> future)
    {
        try {
            return future.join();
        }
        catch (CompletionException e) {
            throw rethrow(e);
        }
    }

    private static void awaitAll(List<CompletableFuture<Void>> futures)
    {
        RuntimeException failure = null;
        for (CompletableFuture<Void> future : ImmutableList.copyOf(futures)) {
            try {
                future.join();
            }
            catch (CompletionException e) {
                if (failure == null) {
                    failure = rethrow(e);
                }
                else {
                    failure.addSuppressed(e.getCause());
                }
            }
        }
        if (failure != null) {
            throw failure;
        }
    }

    private static RuntimeException rethrow(CompletionException e)
    {
        Throwable cause = e.getCause();
        if (cause instanceof RuntimeException runtimeException) {
            return runtimeException;
        }
        if (cause instanceof Error error) {
            throw error;
        }
        return e;
    }
}
