/*
 *  Copyright 2026 Curity AB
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

/**
 * A cause-free, AWS-agnostic exception used as the cause of the alarm exceptions thrown by
 * [DynamoDBClient]. The original AWS exception is logged server-side for diagnostics, but is never
 * attached to the throwable that propagates to the response renderers
 */
internal class SanitizedDataSourceException :
    RuntimeException("The request to the configured data source could not be completed")
