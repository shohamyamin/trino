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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import io.trino.execution.QueryIdGenerator;
import io.trino.plugin.opa.HttpClientUtils.InstrumentedHttpClient;
import io.trino.spi.connector.CatalogSchemaTableName;
import io.trino.spi.security.AccessDeniedException;
import io.trino.spi.security.Identity;
import io.trino.spi.security.SystemSecurityContext;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.concurrent.atomic.AtomicInteger;

import static io.trino.plugin.opa.TestConstants.NO_ACCESS_RESPONSE;
import static io.trino.plugin.opa.TestConstants.OK_RESPONSE;
import static io.trino.plugin.opa.TestConstants.OPA_SERVER_URI;
import static io.trino.plugin.opa.TestConstants.SERVER_ERROR_RESPONSE;
import static io.trino.plugin.opa.TestConstants.TEST_IDENTITY;
import static io.trino.plugin.opa.TestConstants.simpleOpaConfig;
import static io.trino.plugin.opa.TestHelpers.createMockHttpClient;
import static io.trino.plugin.opa.TestHelpers.createOpaAuthorizer;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestOpaQueryRequestDeduplication
{
    private static final QueryIdGenerator QUERY_IDS = new QueryIdGenerator();
    private static final CatalogSchemaTableName TABLE = new CatalogSchemaTableName("my_catalog", "my_schema", "my_table");

    @Test
    void testIdenticalRequestsOfOneQueryAreSentOnce()
    {
        InstrumentedHttpClient httpClient = createMockHttpClient(OPA_SERVER_URI, _ -> OK_RESPONSE);
        OpaAccessControl authorizer = createOpaAuthorizer(simpleOpaConfig(), httpClient);
        SystemSecurityContext context = newQueryContext(TEST_IDENTITY);

        for (int i = 0; i < 5; i++) {
            authorizer.checkCanSelectFromColumns(context, TABLE, ImmutableSet.of("a", "b"));
            authorizer.canAccessCatalog(context, "my_catalog");
        }
        assertThat(httpClient.getRequests()).hasSize(2);

        // another resource, operation or column set is a different request
        authorizer.checkCanSelectFromColumns(context, TABLE, ImmutableSet.of("a"));
        authorizer.checkCanShowColumns(context, TABLE);
        assertThat(httpClient.getRequests()).hasSize(4);
    }

    @Test
    void testRequestsAreNotSharedBetweenQueriesOrIdentities()
    {
        InstrumentedHttpClient httpClient = createMockHttpClient(OPA_SERVER_URI, _ -> OK_RESPONSE);
        OpaAccessControl authorizer = createOpaAuthorizer(simpleOpaConfig(), httpClient);

        authorizer.canAccessCatalog(newQueryContext(TEST_IDENTITY), "my_catalog");
        authorizer.canAccessCatalog(newQueryContext(TEST_IDENTITY), "my_catalog");
        SystemSecurityContext query = newQueryContext(TEST_IDENTITY);
        authorizer.canAccessCatalog(query, "my_catalog");
        authorizer.canAccessCatalog(new SystemSecurityContext(Identity.ofUser("other-user"), query.getQueryId(), query.getQueryStart()), "my_catalog");
        authorizer.canAccessCatalog(new SystemSecurityContext(Identity.forUser(TEST_IDENTITY.getUser()).build(), query.getQueryId(), query.getQueryStart()), "my_catalog");
        assertThat(httpClient.getRequests()).hasSize(5);
    }

    @Test
    void testDeniedDecisionIsReusedWithinQuery()
    {
        InstrumentedHttpClient httpClient = createMockHttpClient(OPA_SERVER_URI, _ -> NO_ACCESS_RESPONSE);
        OpaAccessControl authorizer = createOpaAuthorizer(simpleOpaConfig(), httpClient);
        SystemSecurityContext context = newQueryContext(TEST_IDENTITY);

        for (int i = 0; i < 3; i++) {
            assertThatThrownBy(() -> authorizer.checkCanSelectFromColumns(context, TABLE, ImmutableSet.of("a")))
                    .isInstanceOf(AccessDeniedException.class);
        }
        assertThat(httpClient.getRequests()).hasSize(1);
    }

    @Test
    void testFailedRequestIsSentAgain()
    {
        AtomicInteger requests = new AtomicInteger();
        InstrumentedHttpClient httpClient = createMockHttpClient(OPA_SERVER_URI, _ -> requests.incrementAndGet() == 1 ? SERVER_ERROR_RESPONSE : OK_RESPONSE);
        OpaAccessControl authorizer = createOpaAuthorizer(simpleOpaConfig(), httpClient);
        SystemSecurityContext context = newQueryContext(TEST_IDENTITY);

        assertThatThrownBy(() -> authorizer.canAccessCatalog(context, "my_catalog"))
                .isInstanceOf(OpaQueryException.OpaServerError.class);
        assertThat(authorizer.canAccessCatalog(context, "my_catalog")).isTrue();
        assertThat(authorizer.canAccessCatalog(context, "my_catalog")).isTrue();
        assertThat(httpClient.getRequests()).hasSize(2);
    }

    @Test
    void testParallelFilteringRequestsAreDeduplicated()
    {
        InstrumentedHttpClient httpClient = createMockHttpClient(OPA_SERVER_URI, _ -> OK_RESPONSE);
        OpaAccessControl authorizer = createOpaAuthorizer(simpleOpaConfig(), httpClient);
        SystemSecurityContext context = newQueryContext(TEST_IDENTITY);

        ImmutableSet<String> catalogs = ImmutableSet.of("catalog_one", "catalog_two", "catalog_three");
        assertThat(authorizer.filterCatalogs(context, catalogs)).isEqualTo(catalogs);
        assertThat(authorizer.filterCatalogs(context, catalogs)).isEqualTo(catalogs);
        assertThat(httpClient.getRequests()).hasSize(3);
    }

    @Test
    void testDeduplicationDisabled()
    {
        InstrumentedHttpClient httpClient = createMockHttpClient(OPA_SERVER_URI, _ -> OK_RESPONSE);
        OpaAccessControl authorizer = createOpaAuthorizer(simpleOpaConfig().setDeduplicateQueryRequests(false), httpClient);
        SystemSecurityContext context = newQueryContext(TEST_IDENTITY);

        for (int i = 0; i < 3; i++) {
            authorizer.canAccessCatalog(context, "my_catalog");
        }
        assertThat(httpClient.getRequests()).hasSize(3);
    }

    @Test
    void testRequestsWithoutQueryAreNotDeduplicated()
    {
        InstrumentedHttpClient httpClient = createMockHttpClient(OPA_SERVER_URI, _ -> OK_RESPONSE);
        OpaAccessControl authorizer = createOpaAuthorizer(simpleOpaConfig(), httpClient);

        for (int i = 0; i < 3; i++) {
            authorizer.checkCanViewQueryOwnedBy(TEST_IDENTITY, Identity.ofUser("owner"));
        }
        assertThat(authorizer.filterViewQueryOwnedBy(TEST_IDENTITY, ImmutableList.of(Identity.ofUser("owner")))).hasSize(1);
        assertThat(httpClient.getRequests()).hasSize(4);
    }

    private static SystemSecurityContext newQueryContext(Identity identity)
    {
        return new SystemSecurityContext(identity, QUERY_IDS.createNextQueryId(), Instant.now());
    }
}
