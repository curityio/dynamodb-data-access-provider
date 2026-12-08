/*
 *  Copyright 2022 Curity AB
 *
 *  Licensed under the Apache License, Version 2.0 (the "License");
 *  you may not use this file except in compliance with the License.
 *  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 */

package io.curity.identityserver.plugin.dynamodb

import io.curity.identityserver.plugin.dynamodb.DynamoDBUserAccountDataAccessProvider.AccountsTable
import io.curity.identityserver.plugin.dynamodb.DynamoDBUserAccountDataAccessProvider.Companion.COUNTBY_OPERATION
import io.curity.identityserver.plugin.dynamodb.DynamoDBUserAccountDataAccessProvider.Companion.GETALLBY_OPERATION
import io.curity.identityserver.plugin.dynamodb.configuration.DynamoDBDataAccessProviderConfiguration
import org.junit.jupiter.api.Assertions
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.Arguments
import org.junit.jupiter.params.provider.MethodSource
import org.mockito.kotlin.any
import org.mockito.kotlin.argumentCaptor
import org.mockito.kotlin.doReturn
import org.mockito.kotlin.mock
import org.mockito.kotlin.verify
import org.mockito.kotlin.whenever
import se.curity.identityserver.sdk.attribute.AccountAttributes
import se.curity.identityserver.sdk.attribute.Attribute
import se.curity.identityserver.sdk.attribute.Attributes
import se.curity.identityserver.sdk.attribute.scim.v2.ResourceAttributes
import se.curity.identityserver.sdk.data.query.ResourceQuery
import se.curity.identityserver.sdk.data.update.AttributeReplacements
import se.curity.identityserver.sdk.data.update.AttributeUpdate
import se.curity.identityserver.sdk.datasource.query.AttributesFiltering
import se.curity.identityserver.sdk.service.Json
import se.curity.identityserver.sdk.service.authentication.TenantId
import software.amazon.awssdk.services.dynamodb.model.AttributeValue
import software.amazon.awssdk.services.dynamodb.model.GetItemRequest
import software.amazon.awssdk.services.dynamodb.model.GetItemResponse
import software.amazon.awssdk.services.dynamodb.model.QueryRequest
import software.amazon.awssdk.services.dynamodb.model.QueryResponse
import software.amazon.awssdk.services.dynamodb.model.Select
import software.amazon.awssdk.services.dynamodb.model.TransactWriteItemsRequest
import java.util.Optional

class DynamoDBUserAccountDataAccessProviderTest {
    private val jsonHandler = mock<Json> {
        on { fromJson(PROFILE_JSON) } doReturn mapOf(NICK_NAME_ATTRIBUTE to NICK_NAME)
        on { fromJson(PROFILE_JSON_WITH_COPY) } doReturn
                mapOf(NICK_NAME_ATTRIBUTE to NICK_NAME, CREDENTIAL_ATTRIBUTES to STALE_CREDENTIAL_STATE)
        on { fromAttributes(any()) } doReturn PROFILE_JSON
    }
    private val tenantId = mock<TenantId>()
    private val configuration = mock<DynamoDBDataAccessProviderConfiguration> {
        on { getTableNamePrefix() } doReturn Optional.empty()
        on { getJsonHandler() } doReturn jsonHandler
        on { getTenantId() } doReturn tenantId
    }
    private val dynamoDBClient = mock<DynamoDBClient>()
    private val featureId = DynamoDBSecondaryIndexFeatureCheck.buildFeatureId(
        AccountsTable.name(configuration),
        AccountsTable.userNameInitialUserNameIndex
    )
    private val dap = DynamoDBUserAccountDataAccessProvider(dynamoDBClient, configuration)

    @Test
    fun `getAllBy throws when feature is not supported`() {
        whenever(dynamoDBClient.supportsFeature(featureId)).doReturn(false)

        val exception = Assertions.assertThrows(UnsupportedOperationException::class.java) {
            dap.getAllBy(false, null, null)
        }
        Assertions.assertEquals(GETALLBY_OPERATION, exception.message)
        verify(dynamoDBClient).supportsFeature(featureId)
    }

    @Test
    fun `getAllBy queries DynamoDB`() {
        val request = createQueryRequest().build()
        whenever(dynamoDBClient.supportsFeature(featureId)).doReturn(true)
        whenever(dynamoDBClient.query(request)).doReturn(QueryResponse.builder().build())
        val filter = AttributesFiltering(
            AttributesFiltering.FilterAttribute.USER_NAME, AttributesFiltering.FilterType.BEGINS_WITH,
            FILTER_VALUE
        )

        val result = dap.getAllBy(false, null, null, filter)

        Assertions.assertNotNull(result)
        Assertions.assertNotNull(result.items)
        Assertions.assertEquals(0, result.items.size)
        Assertions.assertEquals(Optional.empty<String>(), result.cursor)
        verify(dynamoDBClient).supportsFeature(featureId)
        verify(dynamoDBClient).query(request)
    }

    @Test
    fun `getCountBy throws when feature is not supported`() {
        whenever(dynamoDBClient.supportsFeature(featureId)).doReturn(false)

        val exception = Assertions.assertThrows(UnsupportedOperationException::class.java) {
            dap.getCountBy(false)
        }
        Assertions.assertEquals(COUNTBY_OPERATION, exception.message)
        verify(dynamoDBClient).supportsFeature(featureId)
    }

    @Test
    fun `getCountBy queries DynamoDB`() {
        val request = createQueryRequest().select(Select.COUNT).limit(null).build()
        whenever(dynamoDBClient.supportsFeature(featureId)).doReturn(true)
        whenever(dynamoDBClient.query(request)).doReturn(QueryResponse.builder().count(10).build())
        val filter = AttributesFiltering(
            AttributesFiltering.FilterAttribute.USER_NAME, AttributesFiltering.FilterType.BEGINS_WITH,
            FILTER_VALUE
        )

        val result = dap.getCountBy(false, filter)

        Assertions.assertEquals(10, result)
        verify(dynamoDBClient).supportsFeature(featureId)
        verify(dynamoDBClient).query(request)
    }

    @ParameterizedTest(name = "credential state in {0}")
    @MethodSource("itemsWithCredentialState")
    fun `account read does not return credential attributes`(
        @Suppress("UNUSED_PARAMETER") stateLocation: String,
        item: Map<String, AttributeValue>
    ) {
        returnOnGetItem(item)

        val account = dap.getById(ACCOUNT_ID)!!

        Assertions.assertFalse(account.contains(CREDENTIAL_ATTRIBUTES))
        Assertions.assertNull(account.password)
        Assertions.assertEquals(USER_NAME, account.userName)
        Assertions.assertEquals(NICK_NAME, account[NICK_NAME_ATTRIBUTE].value)
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("singleAccountReads")
    fun `no single account read returns credential attributes`(
        @Suppress("UNUSED_PARAMETER") readName: String,
        read: (DynamoDBUserAccountDataAccessProvider) -> ResourceAttributes<*>?
    ) {
        returnOnGetItem(accountItem(CREDENTIAL_STATE_COLUMN, PROFILE_WITH_COPY))

        val account = read(dap)!!

        Assertions.assertFalse(account.contains(CREDENTIAL_ATTRIBUTES))
        Assertions.assertEquals(USER_NAME, account[AccountAttributes.USER_NAME].value)
    }

    @Test
    fun `getAllBy does not return credential attributes`() {
        whenever(dynamoDBClient.supportsFeature(featureId)).doReturn(true)
        whenever(dynamoDBClient.query(any<QueryRequest>())).doReturn(
            QueryResponse.builder().items(accountItem(CREDENTIAL_STATE_COLUMN, PROFILE_WITH_COPY)).build()
        )
        val filter = AttributesFiltering(
            AttributesFiltering.FilterAttribute.USER_NAME, AttributesFiltering.FilterType.BEGINS_WITH,
            FILTER_VALUE
        )

        val result = dap.getAllBy(false, null, null, filter)

        Assertions.assertEquals(1, result.items.size)
        Assertions.assertFalse(result.items.first().contains(CREDENTIAL_ATTRIBUTES))
        Assertions.assertEquals(USER_NAME, result.items.first().userName)
    }

    @Test
    fun `create does not store credential attributes sent by the caller`() {
        dap.create(
            AccountAttributes.fromMap(
                mapOf(
                    "userName" to USER_NAME, "active" to true, NICK_NAME_ATTRIBUTE to NICK_NAME,
                    CREDENTIAL_ATTRIBUTES to STALE_CREDENTIAL_STATE
                )
            )
        )

        val profile = storedProfileAttributes()
        Assertions.assertFalse(profile.contains(CREDENTIAL_ATTRIBUTES))
        Assertions.assertEquals(NICK_NAME, profile[NICK_NAME_ATTRIBUTE].value)
    }

    @Test
    fun `update keeps the credential attributes column and does not copy it to the profile attributes`() {
        returnOnGetItem(accountItem(CREDENTIAL_STATE_COLUMN, PROFILE_WITH_COPY))

        dap.update(
            AccountAttributes.fromMap(
                mapOf(
                    "id" to ACCOUNT_ID, "userName" to USER_NAME, "active" to true, NICK_NAME_ATTRIBUTE to NICK_NAME,
                    CREDENTIAL_ATTRIBUTES to STALE_CREDENTIAL_STATE
                )
            ),
            ResourceQuery.Exclusions.none()
        )

        val profile = storedProfileAttributes()
        Assertions.assertFalse(profile.contains(CREDENTIAL_ATTRIBUTES))
        Assertions.assertEquals(NICK_NAME, profile[NICK_NAME_ATTRIBUTE].value)
        assertWrittenItemsKeepCredentialStateColumn()
    }

    @Test
    fun `patch removes a credential attributes copy left in the profile attributes`() {
        returnOnGetItem(accountItem(CREDENTIAL_STATE_COLUMN, PROFILE_WITH_COPY))

        dap.patch(
            ACCOUNT_ID,
            AttributeUpdate(AttributeReplacements.of(listOf(Attribute.of(NICK_NAME_ATTRIBUTE, "Bob")))),
            ResourceQuery.Exclusions.none()
        )

        val profile = storedProfileAttributes()
        Assertions.assertFalse(profile.contains(CREDENTIAL_ATTRIBUTES))
        Assertions.assertEquals("Bob", profile[NICK_NAME_ATTRIBUTE].value)
        assertWrittenItemsKeepCredentialStateColumn()
    }

    private fun returnOnGetItem(item: Map<String, AttributeValue>) {
        whenever(dynamoDBClient.getItem(any<GetItemRequest>())).doReturn(GetItemResponse.builder().item(item).build())
    }

    private fun storedProfileAttributes(): Attributes {
        val captor = argumentCaptor<Attributes>()
        verify(jsonHandler).fromAttributes(captor.capture())
        return captor.firstValue
    }

    private fun assertWrittenItemsKeepCredentialStateColumn() {
        val captor = argumentCaptor<TransactWriteItemsRequest>()
        verify(dynamoDBClient).transactionWriteItems(captor.capture())
        val writtenItems = captor.firstValue.transactItems().map { it.put().item() }
        Assertions.assertEquals(2, writtenItems.size) // main item and userName item
        writtenItems.forEach {
            Assertions.assertEquals(CREDENTIAL_STATE, AccountsTable.credentialAttributes.optionalFrom(it))
        }
    }

    private fun createQueryRequest(): QueryRequest.Builder {
        return QueryRequest.builder()
            .tableName(AccountsTable.name(configuration))
            .indexName(AccountsTable.userNameInitialUserNameIndex.name)
            .limit(DEFAULT_PAGE_SIZE + 1)
            .keyConditionExpression("#userNameInitial = :userNameInitial_1 AND begins_with(#userName, :userName_1)")
            .expressionAttributeNames(mapOf("#userNameInitial" to "userNameInitial", "#userName" to "userName"))
            .expressionAttributeValues(
                mapOf(
                    ":userNameInitial_1" to AccountsTable.userNameInitial.toAttrValue(
                        AccountsTable.userNameInitial.toInitials(tenantId, FILTER_VALUE)
                    ),
                    ":userName_1" to AccountsTable.userName.toAttrValue(FILTER_VALUE)
                )
            )
    }

    companion object {
        private const val FILTER_VALUE = "test"
        private const val ACCOUNT_ID = "1234"
        private const val USER_NAME = "alice"
        private const val NICK_NAME_ATTRIBUTE = "nickName"
        private const val NICK_NAME = "Al"
        private const val CREDENTIAL_ATTRIBUTES = "credentialAttributes"
        private const val CREDENTIAL_STATE = """{"history":{"history":[{"passwordData":"current"}]}}"""
        private const val STALE_CREDENTIAL_STATE = """{"history":{"history":[{"passwordData":"previous"}]}}"""

        // the Json service is mocked, so these only need to be distinct
        private const val PROFILE_JSON = "profile"
        private const val PROFILE_JSON_WITH_COPY = "profile with a copy of the credential state"

        private val CREDENTIAL_STATE_COLUMN = AccountsTable.credentialAttributes.toNameValuePair(CREDENTIAL_STATE)
        private val PROFILE = AccountsTable.attributes.toNameValuePair(PROFILE_JSON)
        private val PROFILE_WITH_COPY = AccountsTable.attributes.toNameValuePair(PROFILE_JSON_WITH_COPY)

        private fun accountItem(vararg extra: Pair<String, AttributeValue>): Map<String, AttributeValue> =
            linkedMapOf(
                AccountsTable.pk.toNameValuePair("ai#$ACCOUNT_ID"),
                AccountsTable.accountId.toNameValuePair(ACCOUNT_ID),
                AccountsTable.userName.toNameValuePair(USER_NAME),
                AccountsTable.active.toNameValuePair(true),
                AccountsTable.version.toNameValuePair(1L),
                AccountsTable.created.toNameValuePair(1L),
                AccountsTable.updated.toNameValuePair(2L),
                AccountsTable.password.toNameValuePair("hashed password"),
                *extra
            )

        @JvmStatic
        fun itemsWithCredentialState(): List<Arguments> = listOf(
            Arguments.of("no place", accountItem(PROFILE)),
            Arguments.of("the column", accountItem(CREDENTIAL_STATE_COLUMN, PROFILE)),
            Arguments.of("the profile attributes", accountItem(PROFILE_WITH_COPY)),
            Arguments.of(
                "the column, then the profile attributes", accountItem(CREDENTIAL_STATE_COLUMN, PROFILE_WITH_COPY)
            ),
            Arguments.of(
                "the profile attributes, then the column", accountItem(PROFILE_WITH_COPY, CREDENTIAL_STATE_COLUMN)
            ),
        )

        @JvmStatic
        fun singleAccountReads(): List<Arguments> {
            val all = ResourceQuery.Exclusions.none()
            val read = { block: (DynamoDBUserAccountDataAccessProvider) -> ResourceAttributes<*>? -> block }
            return listOf(
                Arguments.of("getById", read { it.getById(ACCOUNT_ID, all) }),
                Arguments.of("getByUserName", read { it.getByUserName(USER_NAME, all) }),
                Arguments.of("getByEmail", read { it.getByEmail("alice@example.com", all) }),
                Arguments.of("getByPhone", read { it.getByPhone("123456789", all) }),
                Arguments.of(
                    "getById asking for the attribute",
                    read {
                        it.getById(
                            ACCOUNT_ID,
                            ResourceQuery.Inclusions.of(listOf(AccountAttributes.USER_NAME, CREDENTIAL_ATTRIBUTES))
                        )
                    }
                ),
            )
        }
    }
}