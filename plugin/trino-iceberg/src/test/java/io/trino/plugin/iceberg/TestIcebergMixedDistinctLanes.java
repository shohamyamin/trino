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
package io.trino.plugin.iceberg;

import com.google.common.collect.ImmutableMap;
import io.airlift.json.JsonCodecFactory;
import io.airlift.json.JsonMapperProvider;
import io.trino.Session;
import io.trino.spi.type.Type;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.AggregationNode.GroupingSetDescriptor;
import io.trino.testing.DistributedQueryRunner;
import io.trino.testing.QueryRunner.MaterializedResultWithPlan;
import io.trino.type.TypeDeserializer;
import jdk.jfr.Recording;
import jdk.jfr.consumer.RecordedMethod;
import jdk.jfr.consumer.RecordingFile;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.function.Supplier;

import static io.trino.sql.planner.optimizations.PlanNodeSearcher.searchFrom;
import static io.trino.sql.planner.plan.AggregationNode.Step.FINAL;
import static io.trino.sql.planner.plan.AggregationNode.Step.PARTIAL;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestIcebergMixedDistinctLanes
{
    @Test
    public void testDistributedMixedDistinct(@TempDir Path directory)
            throws Exception
    {
        Session session = testSessionBuilder()
                .setCatalog("iceberg")
                .setSchema("test")
                .build();
        try (DistributedQueryRunner runner = DistributedQueryRunner.builder(session)
                .setWorkerCount(2)
                .addCoordinatorProperty("node-scheduler.include-coordinator", "false")
                .build()) {
            runner.installPlugin(new TestingIcebergPlugin(directory));
            runner.createCatalog("iceberg", "iceberg");
            runner.execute("CREATE SCHEMA test");
            runner.execute("CREATE TABLE items (k integer, flag boolean, amount decimal(25, 2), x integer, y integer, z varchar)");
            runner.execute("""
                    INSERT INTO items VALUES
                        (1, true, 10.25, 1, 11, 'a'),
                        (1, false, 10.25, 1, NULL, 'b'),
                        (2, false, NULL, NULL, NULL, NULL),
                        (NULL, true, 12.50, 1, 5, 'a')
                    """);
            runner.execute("""
                    INSERT INTO items VALUES
                        (1, true, 10.25, 1, 11, 'a'),
                        (1, NULL, -0.50, 2, 11, 'a'),
                        (2, NULL, NULL, NULL, NULL, NULL),
                        (NULL, true, 12.50, 1, 5, 'a'),
                        (NULL, NULL, NULL, NULL, 6, 'b')
                    """);
            String query = """
                    SELECT k, count(*), count_if(flag), sum(amount),
                           count(DISTINCT x), sum(DISTINCT y), count(DISTINCT z), sum(DISTINCT amount)
                    FROM items
                    GROUP BY k
                    """;
            var expected = runner.execute("""
                    VALUES (1, BIGINT '4', BIGINT '2', 30.25, BIGINT '2', BIGINT '11', BIGINT '2', 9.75),
                           (2, 2, 0, NULL, 0, NULL, 0, NULL),
                           (NULL, 3, 2, 25.00, 1, 11, 2, 12.50)
                    """);
            var compact = checkLanes(directory.resolve("automatic.jfr"), true, () -> runner.executeWithPlan(session, query));
            assertThat(compact.result().getMaterializedRows()).containsExactlyInAnyOrderElementsOf(expected.getMaterializedRows());
            assertMixedDistinctPlan(compact);

            // QUERY retry keeps the GroupId rewrite but disables compact accumulator IDs.
            Session generic = Session.builder(session)
                    .setSystemProperty("retry_policy", "QUERY")
                    .build();
            var control = checkLanes(directory.resolve("generic.jfr"), false, () -> runner.executeWithPlan(generic, query));
            assertMixedDistinctPlan(control);
            assertThat(control.result().getTypes()).isEqualTo(compact.result().getTypes());
            assertThat(control.result().getMaterializedRows()).containsExactlyInAnyOrderElementsOf(compact.result().getMaterializedRows());

            String overflow = """
                    SELECT k, count(*), count_if(flag), sum(DECIMAL '99999999999999999999999999999999999999'),
                           count(DISTINCT x), count(DISTINCT y)
                    FROM items GROUP BY k
                    """;
            checkLanes(directory.resolve("overflow.jfr"), true, () ->
                    assertThatThrownBy(() -> runner.execute(session, overflow)).hasMessageContaining("Decimal overflow"));
            assertThatThrownBy(() -> runner.execute(generic, overflow)).hasMessageContaining("Decimal overflow");

            var groupingSets = checkLanes(directory.resolve("grouping-sets.jfr"), false, () -> runner.executeWithPlan(session, """
                    SELECT grouping(k), k, count(*), count_if(flag), sum(amount)
                    FROM items GROUP BY GROUPING SETS ((k), ())
                    """));
            assertThat(markedAggregations(groupingSets)).isEmpty();
            assertThat(groupingSets.result().getMaterializedRows())
                    .containsExactlyInAnyOrderElementsOf(runner.execute("""
                            VALUES (0, 1, BIGINT '4', BIGINT '2', 30.25), (0, 2, 2, 0, NULL),
                                   (0, NULL, 3, 2, 25.00), (1, NULL, 9, 4, 55.25)
                            """).getMaterializedRows());
        }
    }

    private static void assertMixedDistinctPlan(MaterializedResultWithPlan result)
    {
        var mapper = new JsonMapperProvider()
                .withJsonDeserializers(ImmutableMap.of(Type.class, new TypeDeserializer(TESTING_TYPE_MANAGER)))
                .get();
        var codec = new JsonCodecFactory(mapper).jsonCodec(GroupingSetDescriptor.class);
        assertThat(markedAggregations(result))
                .allSatisfy(node -> {
                    GroupingSetDescriptor descriptor = node.getGroupingSets();
                    var groupId = descriptor.getMixedDistinctGroupId().orElseThrow();
                    assertThat(node.getGroupingKeys()).contains(groupId);
                    var roundTrip = codec.fromJson(codec.toJson(descriptor));
                    assertThat(roundTrip.getMixedDistinctGroupId()).contains(groupId);
                    assertThat(roundTrip.getGroupingKeys()).isEqualTo(node.getGroupingKeys());
                })
                .extracting(AggregationNode::getStep)
                .containsExactlyInAnyOrder(PARTIAL, FINAL);
    }

    private static List<AggregationNode> markedAggregations(MaterializedResultWithPlan result)
    {
        return searchFrom(result.queryPlan().orElseThrow().getRoot())
                .whereIsInstanceOfAny(AggregationNode.class)
                .findAll().stream()
                .map(AggregationNode.class::cast)
                .filter(node -> node.getGroupingSets().getMixedDistinctGroupId().isPresent())
                .toList();
    }

    private static <T> T checkLanes(Path trace, boolean expected, Supplier<T> action)
            throws IOException
    {
        // The coordinator's plan alone cannot tell whether a worker selected the compact builder.
        try (Recording recording = new Recording()) {
            String method = "io.trino.operator.aggregation.builder.InMemoryHashAggregationBuilder$MixedDistinctGroups::selectAndRemap";
            recording.enable("jdk.MethodTrace")
                    .with("filter", method)
                    .withoutThreshold()
                    .withoutStackTrace();
            recording.start();
            T result = action.get();
            recording.stop();
            recording.dump(trace);
            boolean invoked = RecordingFile.readAllEvents(trace).stream()
                    .filter(event -> event.getEventType().getName().equals("jdk.MethodTrace"))
                    .map(event -> event.<RecordedMethod>getValue("method"))
                    .anyMatch(recorded -> method.equals(recorded.getType().getName() + "::" + recorded.getName()));
            assertThat(invoked).as("compact group remapping for %s", trace.getFileName()).isEqualTo(expected);
            return result;
        }
    }
}
