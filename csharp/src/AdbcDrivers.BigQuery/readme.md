<!--

 Copyright (c) 2025 ADBC Drivers Contributors

 This file has been modified from its original version, which is
 under the Apache License:

 Licensed to the Apache Software Foundation (ASF) under one
 or more contributor license agreements.  See the NOTICE file
 distributed with this work for additional information
 regarding copyright ownership.  The ASF licenses this file
 to you under the Apache License, Version 2.0 (the
 "License"); you may not use this file except in compliance
 with the License.  You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

 Unless required by applicable law or agreed to in writing, software
 distributed under the License is distributed on an "AS IS" BASIS,
 WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 See the License for the specific language governing permissions and
 limitations under the License.

-->

# BigQuery

![Vendor: BigQuery](https://img.shields.io/badge/vendor-BigQuery-blue?style=flat-square)
![Implementation: C#](https://img.shields.io/badge/language-C%23-violet?style=flat-square)
![Status: Beta](https://img.shields.io/badge/status-beta-yellow?style=flat-square)

[![NuGet: AdbcDrivers.BigQuery](https://img.shields.io/nuget/v/AdbcDrivers.BigQuery)](https://www.nuget.org/packages/AdbcDrivers.BigQuery)

The BigQuery ADBC driver wraps a [BigQueryClient](https://cloud.google.com/dotnet/docs/reference/Google.Cloud.BigQuery.V2/latest/Google.Cloud.BigQuery.V2.BigQueryClient) object for working with [BigQuery](https://cloud.google.com/bigquery/) data.

# Supported Features

## Authentication

The ADBC driver supports both Service and User accounts for use with [BigQuery authentication](https://cloud.google.com/bigquery/docs/authentication/).

## Authorization

The ADBC driver passes the configured credentials to BigQuery, but you may need to ensure the credentials have proper [authorization](https://cloud.google.com/bigquery/docs/authorization/) to perform operations such as read and write.

## Parameters

### SQL query parameters

`Bind` and `BindStream` support a single row of positional query parameters for
GoogleSQL `?` placeholders. The bindings are used by both query-submission paths
and by non-ingest `ExecuteUpdate`. Rebinding replaces the previous values.
If stream materialization fails, subsequent executions retain that failure until
`Bind` or `BindStream` supplies a new binding; the remaining rows are never retried
as a different parameter set.
Bindings are serialized separately from SQL; callers must not quote or escape
parameter values as SQL literals. Legacy SQL is rejected when parameters are bound.

Supported Arrow scalar types are boolean, signed integers, unsigned integers
within INT64 range, float/double, UTF-8 text, binary, date, time, timestamp, and
decimal128/256 within BigQuery NUMERIC/BIGNUMERIC precision and scale limits.
Null values retain their Arrow types. Temporal values must fit BigQuery's
microsecond precision; finer nonzero fractions are rejected rather than truncated.
Unzoned timestamps map to DATETIME and zoned timestamps map to TIMESTAMP.
The Arrow timestamp-with-offset extension also maps to TIMESTAMP, preserving
the UTC instant rather than interpreting the local clock as UTC.
Duration/interval, nested types, named parameters, and multiple parameter rows
are not supported by this query-binding implementation. Bulk ingestion retains
its existing batch/stream behavior.

For durations represented exactly in Int64 microseconds, callers can explicitly
bind the count and construct an interval in GoogleSQL with
`JUSTIFY_INTERVAL(INTERVAL ? MICROSECOND)` instead of binding an Arrow duration.

#### Live validation

`QueryParameterLiveTests` uses the existing `BIGQUERY_TEST_CONFIG_FILE` credential
configuration to validate both query-submission APIs directly against BigQuery.
The tests run constant SELECTs without creating datasets or tables, and check
scalar types, Unicode/control characters, typed nulls, exact Int64 values, and
rebinding on the same statement. They are skipped when no test configuration
is supplied.

From the `csharp` directory:

```powershell
dotnet test .\test\AdbcDrivers.BigQuery.Tests\AdbcDrivers.BigQuery.Tests.csproj --framework net8.0 --filter "FullyQualifiedName~QueryParameterLiveTests"
```

### Driver configuration

The following parameters can be used to configure the driver behavior. The parameters are case sensitive.

**adbc.bigquery.access_token**<br>
&nbsp;&nbsp;&nbsp;&nbsp;Sets the access token to use as the credential. Currently, this is for Microsoft Entra, but this could be used for other OAuth implementations as well.

**adbc.bigquery.audience_uri**<br>
&nbsp;&nbsp;&nbsp;&nbsp;Sets the audience URI for the authentication token. Currently, this is for Microsoft Entra, but this could be used for other OAuth implementations as well.

**adbc.bigquery.service_account_impersonation_email**<br>
&nbsp;&nbsp;&nbsp;&nbsp;Optional. The Google service account to impersonate after the token exchange, so queries run as that account rather than as the federated caller. Only supported when `adbc.bigquery.auth_type` is `aad`; specifying it with other authentication types fails with an error. When omitted, the federated token is used directly. The impersonated token is requested for the scopes in `adbc.bigquery.scopes`, defaulting to `https://www.googleapis.com/auth/cloud-platform`. See [Microsoft Entra](#microsoft-entra) for the workload identity prerequisites.

**adbc.bigquery.allow_large_results**<br>
&nbsp;&nbsp;&nbsp;&nbsp;Sets the [AllowLargeResults](https://cloud.google.com/dotnet/docs/reference/Google.Cloud.BigQuery.V2/latest/Google.Cloud.BigQuery.V2.QueryOptions#Google_Cloud_BigQuery_V2_QueryOptions_AllowLargeResults) value of the QueryOptions to `true` if configured; otherwise, the default is `false`.

**adbc.bigquery.auth_type**<br>
&nbsp;&nbsp;&nbsp;&nbsp;Required. Must be `user`, `aad` (for Microsoft Entra) or `service`.

**adbc.bigquery.billing_project_id**<br>
&nbsp;&nbsp;&nbsp;&nbsp;The [Project ID](https://cloud.google.com/resource-manager/docs/creating-managing-projects) used for accessing billing BigQuery. If not specified, will default to the detected project ID.

**adbc.bigquery.client_id**<br>
&nbsp;&nbsp;&nbsp;&nbsp;The OAuth client ID. Required for `user` authentication.

**adbc.bigquery.client_secret**<br>
&nbsp;&nbsp;&nbsp;&nbsp;The OAuth client secret. Required for `user` authentication.

**adbc.bigquery.proxy_host**<br>
&nbsp;&nbsp;&nbsp;&nbsp;Optional. Sets the hostname or IP address of a forward proxy used for authentication, the BigQuery REST API, and the BigQuery Storage Read and Write APIs. When set, all driver traffic is routed through the proxy. Storage API traffic uses native gRPC over an HTTP `CONNECT` tunnel and continues to transfer Arrow data. These proxy settings mirror the Snowflake ADBC driver's `proxy_host`/`proxy_port`/`proxy_protocol`/`proxy_user`/`proxy_password` options.

**adbc.bigquery.proxy_port**<br>
&nbsp;&nbsp;&nbsp;&nbsp;Optional. Sets the port that the proxy server listens on. Used only when `adbc.bigquery.proxy_host` is set.

**adbc.bigquery.proxy_protocol**<br>
&nbsp;&nbsp;&nbsp;&nbsp;Optional. The scheme used for the client-to-proxy connection: `http` (default) or `https`. This is not the scheme used to reach BigQuery; the driver still tunnels HTTPS to Google via `CONNECT`. Used only when `adbc.bigquery.proxy_host` is set.

**adbc.bigquery.proxy_user**<br>
&nbsp;&nbsp;&nbsp;&nbsp;Optional. Sets the username for proxy authentication. Used only when `adbc.bigquery.proxy_host` is set.

**adbc.bigquery.proxy_password**<br>
&nbsp;&nbsp;&nbsp;&nbsp;Optional. Sets the password for proxy authentication. Used only when `adbc.bigquery.proxy_host` is set.

**adbc.bigquery.client.timeout**<br>
&nbsp;&nbsp;&nbsp;&nbsp;Optional. Sets the timeout (in seconds) for the BigQueryClient. Similar to a ConnectionTimeout.

**adbc.bigquery.auth_json_credential**<br>
&nbsp;&nbsp;&nbsp;&nbsp;Required if using `service` authentication. Must be a `service_account` JSON credential whose `token_uri` (when present) matches the expected Google OAuth2 token endpoint for the configured universe domain.

**adbc.bigquery.get_query_results_options.timeout**<br>
&nbsp;&nbsp;&nbsp;&nbsp;Optional. Sets the timeout (in seconds) for the GetQueryResultsOptions value. If not set, defaults to 5 minutes. Similar to a CommandTimeout.

**adbc.bigquery.maximum_retries**<br>
&nbsp;&nbsp;&nbsp;&nbsp;Optional. The maximum number of retries. Defaults to 5.

**adbc.bigquery.max_fetch_concurrency**<br>
&nbsp;&nbsp;&nbsp;&nbsp;Optional. Sets the [maxStreamCount](https://cloud.google.com/dotnet/docs/reference/Google.Cloud.BigQuery.Storage.V1/latest/Google.Cloud.BigQuery.Storage.V1.BigQueryReadClient#Google_Cloud_BigQuery_Storage_V1_BigQueryReadClient_CreateReadSession_System_String_Google_Cloud_BigQuery_Storage_V1_ReadSession_System_Int32_Google_Api_Gax_Grpc_CallSettings_) for the CreateReadSession method. If not set, defaults to 1.

**adbc.bigquery.ingest.max_in_flight_batches**<br>
&nbsp;&nbsp;&nbsp;&nbsp;Optional **statement** option used by bulk ingestion. A positive integer limiting the number of unacknowledged append requests on one pending write stream; defaults to `4`. Use `1` for sequential appends. One sender writes requests in order while one reader checks responses concurrently. Input reading pauses when the window is full. Each Arrow batch remains one request, so this bounds request count rather than bytes; memory usage depends on batch size. All responses and the final RPC status must succeed before finalization and atomic commit. This option does not create multiple streams or introduce automatic append retries.

**adbc.bigquery.ingest.grpc_compression**<br>
&nbsp;&nbsp;&nbsp;&nbsp;Optional **statement** option used by bulk ingestion. Accepts `gzip` (default) or `none`. Requests gRPC transport compression for append messages in either upload format. Compression trades CPU for reduced network traffic; the performance benefit depends on the data and environment. Set to `none` to disable compression. Unsupported compression fails without falling back to uncompressed appends.

**adbc.bigquery.ingest.format**<br>
&nbsp;&nbsp;&nbsp;&nbsp;Optional **statement** option used by bulk ingestion. Accepts `protobuf` (default) or `arrow`. Both accept Arrow record batches and streams through the same bulk ingestion API. Protobuf converts batches into rows and uses BigQuery's `column_name` annotations to preserve flexible column names, including spaces, at every nesting level. Arrow sends Arrow IPC directly, but the Storage Write API rejects some flexible column names in this format. Set this option before `ExecuteUpdate`, for example `statement.SetOption(BigQueryParameters.IngestFormat, "arrow")`. Both formats use the same pipelining, compression, and atomic commit behavior; there is no automatic fallback between them.

Protobuf ingestion supports signed and unsigned integers (within BigQuery's signed INT64 range), booleans, floats, doubles, strings, binary and fixed-size binary, Decimal128/NUMERIC and Decimal256/BIGNUMERIC, Date32/Date64, times and timestamps in all Arrow time units, structs, and lists of supported non-list types. Decimal values retain their full precision. Temporal values are truncated to microseconds. Protobuf converts NULL lists to empty lists; BigQuery's Arrow write path rejects NULL lists. NULL list elements and directly nested lists are not supported. Unsupported types fail before table creation or replacement.

**adbc.bigquery.multiple_statement.statement_type**<br>
&nbsp;&nbsp;&nbsp;&nbsp;Optional. When executing multiple statements, limit the type of statement returned. If not set, all types of statements are returned.

**adbc.bigquery.multiple_statement.statement_index**<br>
&nbsp;&nbsp;&nbsp;&nbsp;Optional. When executing multiple statements, specify the result of the statement to be returned (Minimum value is 1). If not set, the result of the first statement is returned.

**adbc.bigquery.multiple_statement.use_last_statement**<br>
&nbsp;&nbsp;&nbsp;&nbsp;Optional. When set to `"true"`, returns the last statement matching the statement type and evaluation kind filters. Defaults to `"false"`. When enabled, this option takes precedence over `adbc.bigquery.multiple_statement.statement_index`.

**adbc.bigquery.multiple_statement.evaluation_kind**<br>
&nbsp;&nbsp;&nbsp;&nbsp;Optional. When executing multiple statements, limit the evaluation kind returned. If not set, all evaluation kinds are returned.

**adbc.bigquery.include_constraints_getobjects**<br>
&nbsp;&nbsp;&nbsp;&nbsp;Optional. Some callers do not need the constraint details when they get the table information and can improve the speed of obtaining the results. Setting this value to `"false"` will not include the constraint details. The default value is `"true"`.

**adbc.bigquery.include_public_project_id**<br>
&nbsp;&nbsp;&nbsp;&nbsp;Include the `bigquery-public-data` project ID with the list of project IDs.

**adbc.bigquery.large_results_dataset**<br>
&nbsp;&nbsp;&nbsp;&nbsp;Optional. Sets the dataset ID to use for large results. The dataset needs to be in the same region as the data being queried. If no value is specified, the driver will attempt to use or create `_bqadbc_temp_tables`. A randomly generated table name will be used for the DestinationTable.

**adbc.bigquery.large_results_destination_table**<br>
&nbsp;&nbsp;&nbsp;&nbsp;Optional. Sets the [DestinationTable](https://cloud.google.com/dotnet/docs/reference/Google.Cloud.BigQuery.V2/latest/Google.Cloud.BigQuery.V2.QueryOptions#Google_Cloud_BigQuery_V2_QueryOptions_DestinationTable) value of the QueryOptions if configured. Expects the format to be `{projectId}.{datasetId}.{tableId}` to set the corresponding values in the [TableReference](https://github.com/googleapis/google-api-dotnet-client/blob/6c415c73788b848711e47c6dd33c2f93c76faf97/Src/Generated/Google.Apis.Bigquery.v2/Google.Apis.Bigquery.v2.cs#L9348) class.

**adbc.bigquery.project_id**<br>
&nbsp;&nbsp;&nbsp;&nbsp;The [Project ID](https://cloud.google.com/resource-manager/docs/creating-managing-projects) used for accessing BigQuery. If not specified, will default to detect the projectIds the credentials have access to.

**adbc.bigquery.refresh_token**<br>
&nbsp;&nbsp;&nbsp;&nbsp;The refresh token used for when the generated OAuth token expires. Required for `user` authentication.

**adbc.bigquery.statement.use_job_creation_required_mode**<br>
&nbsp;&nbsp;&nbsp;&nbsp;Optional. When set to `true`, executes queries through the BigQuery `jobs.query` endpoint with `jobCreationMode` set to `JOB_CREATION_REQUIRED`. Complete eligible results returned inline are converted directly to Arrow; paged, incomplete, unsupported, or larger results fall back to the standard job-results and Storage Read API path. Defaults to `false`.

**adbc.bigquery.retry_delay_ms**<br>
&nbsp;&nbsp;&nbsp;&nbsp;Optional The delay between retries. Defaults to 200ms. The retries could take up to `adbc.bigquery.maximum_retries` x `adbc.bigquery.retry_delay_ms` to complete.

**adbc.bigquery.scopes**<br>
&nbsp;&nbsp;&nbsp;&nbsp;Optional. Comma separated list of scopes to include for the credential.

**adbc.bigquery.universe_domain**<br>
&nbsp;&nbsp;&nbsp;&nbsp;Optional. The Google Cloud universe domain to connect to, for example `s3nsapis.fr` for [S3NS](https://www.s3ns.io/). The BigQuery, BigQuery Storage and Security Token Service hosts are derived from it (see [Endpoints to allow](#endpoints-to-allow)); IAM Credentials stays on `iamcredentials.googleapis.com` in every universe. Must be a bare domain name, without scheme, port or path. Defaults to `googleapis.com`. Because credentials are sent to hosts under this domain, only the known universes `googleapis.com`, `googleapis.de` and `s3nsapis.fr` are accepted unless `adbc.bigquery.allow_unknown_universe_domain` is set. Credentials built from an access token (`aad`) are bound to this universe; `service` JSON credentials must have been issued for it, which they record in their `universe_domain` field. `user` authentication always uses `accounts.google.com` and is only supported in the default universe.

**adbc.bigquery.allow_unknown_universe_domain**<br>
&nbsp;&nbsp;&nbsp;&nbsp;Optional. Set to `true` to accept an `adbc.bigquery.universe_domain` that is not a known universe. Defaults to `false`. Applications that let end users supply connection parameters should not pass this one through, so that credentials cannot be redirected to an arbitrary domain.

**adbc.bigquery.use_legacy_sql**<br>
&nbsp;&nbsp;&nbsp;&nbsp;Sets the [UseLegacySql](https://cloud.google.com/dotnet/docs/reference/Google.Cloud.BigQuery.V2/latest/Google.Cloud.BigQuery.V2.QueryOptions#Google_Cloud_BigQuery_V2_QueryOptions_UseLegacySql) value of the QueryOptions to `true` if configured; otherwise, the default is `false`.

**adbc.bigquery.custom_user_agent**<br>
&nbsp;&nbsp;&nbsp;&nbsp;Optional. A string identifying the calling application that is appended to the driver's `User-Agent` header, useful for attributing BigQuery traffic to a specific tool or integration.

## Type Support

There are some limitations to both C# and the C# Arrow implementation that limit how [BigQuery data types](https://cloud.google.com/bigquery/docs/reference/standard-sql/data-types) that can be represented by the ADBC driver. For example, the `BIGNUMERIC` type in BigQuery does not have a large value equivalent to C#.

The following table depicts how the BigQuery ADBC driver converts a BigQuery type to an Arrow type.

| BigQuery Type | Arrow Type | C# Type |
| ----------    | :--------: | :---    |
| BIGNUMERIC | Decimal256    | string |
| BOOL       | Boolean       | bool |
| BYTES      | Binary        | byte[] |
| DATE       | Date32        | DateTime |
| DATETIME   | Timestamp     | DateTime |
| FLOAT64    | Double        | double |
| GEOGRAPHY  | String        | string |
| INT64      | Int64         | long |
| NUMERIC    | Decimal128    | SqlDecimal |
| STRING     | String        | string |
| STRUCT     | String+       | string |
| TIME       | Time64        | long |
| TIMESTAMP  | Timestamp     | DateTimeOffset |

+A JSON string

See [Arrow Schema Details](https://cloud.google.com/bigquery/docs/reference/storage/#arrow_schema_details) for how BigQuery handles Arrow types.

## Microsoft Entra
The driver supports authenticating with a [Microsoft Entra](https://learn.microsoft.com/en-us/entra/fundamentals/what-is-entra) ID. For long running operations, the Entra token may timeout if the operation takes longer than the Entra token's lifetime. The driver has the ability to perform token refreshes by subscribing to the `UpdateToken` delegate on the `BigQueryConnection`. In this scenario, the driver will attempt to perform an operation. If that operation fails due to an Unauthorized error, then the token will be refreshed via the `UpdateToken` delegate.

Sample code to refresh the token:

```
Dictionary<string,string> properties = ...;
BigQueryConnection connection = new BigQueryConnection(properties);
connection.UpdateToken = () => Task.Run(() =>
{
    connection.SetOption(BigQueryParameters.AccessToken, GetAccessToken());
});
```

In the sample above, when a new token is needed, the delegate is invoked and updates the `adbc.bigquery.access_token` parameter on the connection object.

### Service account impersonation

Set `adbc.bigquery.service_account_impersonation_email` to run queries as a shared Google service account instead of as the federated caller. The driver exchanges the Entra token at the Google Security Token Service, then calls [generateAccessToken](https://cloud.google.com/iam/docs/reference/credentials/rest/v1/projects.serviceAccounts/generateAccessToken) to obtain a token for that service account.

This requires:

- `adbc.bigquery.audience_uri` set to a [workload identity pool](https://cloud.google.com/iam/docs/workload-identity-federation) provider, in the form `//iam.googleapis.com/projects/PROJECT_NUMBER/locations/global/workloadIdentityPools/POOL_ID/providers/PROVIDER_ID`.
- The provider configured to accept the Entra application as an audience, with its issuer set to the tenant and an attribute mapping that populates `google.subject`.
- The target service account granting `roles/iam.workloadIdentityUser` to the workload-pool principal whose subject matches the mapped `google.subject`, for example `principal://iam.googleapis.com/projects/PROJECT_NUMBER/locations/global/workloadIdentityPools/POOL_ID/subject/SUBJECT_VALUE`. To grant access to a set of callers instead, map a custom attribute on the provider and use its `principalSet://iam.googleapis.com/projects/PROJECT_NUMBER/locations/global/workloadIdentityPools/POOL_ID/attribute.NAME/VALUE` identifier.
- The service account holding whatever BigQuery roles the queries need, since they now run under its identity.

Scopes come from `adbc.bigquery.scopes` when set, and each comma-separated entry is sent as a separate scope. When it is not set, `https://www.googleapis.com/auth/cloud-platform` is used.

#### Which identity needs which permission

Two identities are involved, and they need different things. The Entra caller needs the service account impersonation grant described below, but it does not need the BigQuery roles used by queries. The service account needs every permission the queries actually use, because they run under its identity.

| Identity | Needs |
| --- | --- |
| Entra caller | A token from the tenant named as the provider's `issuerUri`, with an audience listed in the provider's allowed audiences. In Entra this means the application exposes a scope and the caller has consent for it. |
| Entra caller | `roles/iam.workloadIdentityUser` on the target service account, granted to the workload-pool principal matching the mapped `google.subject`. `roles/iam.serviceAccountTokenCreator` also works, as it likewise grants `iam.serviceAccounts.getAccessToken`. |
| Service account | `roles/bigquery.jobUser` on the project that bills the query, which is `adbc.bigquery.billing_project_id` when set. |
| Service account | `roles/bigquery.dataViewer` on the data being read, granted at project, dataset or table level. |
| Service account | `roles/bigquery.readSessionUser`, required because the driver reads results through the BigQuery Storage Read API. |

The project must also have the IAM Service Account Credentials API (`iamcredentials.googleapis.com`) and the Security Token Service API (`sts.googleapis.com`) enabled, in addition to the BigQuery API.

Both the token exchange and the impersonation call are traced. See [Tracing](#tracing) for the `wif.sts_exchange.*` and `wif.sa_impersonation.*` tags, which record the endpoint, status code, duration and Google correlation id for each step.

## Default Project ID

If a `adbc.bigquery.project_id` is not specified, or if it equals `bigquery-public-data`, the driver will query for the first project ID that is associated with the credentials provided. This will be the project ID that is used to perform queries.

## Large Results

If a result set will contain large results, the `adbc.bigquery.allow_large_results` parameter should be set to `"true"`. If this value is set, a destination must be specified.
The caller can either explicitly specify the fully qualified name of the destination table using the `adbc.bigquery.large_results_destination_table` value, or they can specify
a dataset using the `adbc.bigquery.large_results_dataset` parameter.

Behavior:
- If a destination table is explicitly set, the driver will use that value.
- If only a dataset value is set, the driver will attempt to retrieve the dataset. If the dataset does not exist, the driver will attempt to
  create it. The default table expiration will be set to 1 day. A randomly generated name will be used for the table name.
- If a destination table and a dataset are not specified, the driver will attempt to use or create the `_bqadbc_temp_tables` dataset using the same defaults and label specified above. A randomly generated name will be used for the table name.

## Proxy

The driver routes its HTTP traffic through a forward proxy when `adbc.bigquery.proxy_host` and `adbc.bigquery.proxy_port` are set, including the Microsoft Entra token exchange and service account impersonation calls. When those parameters are not set, the platform default proxy applies: system settings on .NET Framework, and the `HTTPS_PROXY` and `NO_PROXY` environment variables on .NET.

### Endpoints to allow

Environments that allow outbound hosts explicitly need all of the following reachable. The first three are contacted directly by the driver; the last two are used by the Google client libraries it builds on.

The hosts below are for the default universe. When `adbc.bigquery.universe_domain` is set, `googleapis.com` is replaced by that domain for `sts`, `bigquery` and `bigquerystorage`, for example `sts.s3nsapis.fr`, `bigquery.s3nsapis.fr` and `bigquerystorage.s3nsapis.fr` for S3NS. IAM Credentials is not universe-specific: impersonation still calls `iamcredentials.googleapis.com`, so that host must remain reachable in other universes too.

Note that `https://www.googleapis.com/auth/cloud-platform`, the default value of `adbc.bigquery.scopes`, is an OAuth scope identifier rather than a host the driver connects to. It does not need to be allowed.

| Host | Used for |
| --- | --- |
| `sts.googleapis.com` | Security Token Service exchange, `aad` authentication only |
| `iamcredentials.googleapis.com` | `generateAccessToken`, only when `adbc.bigquery.service_account_impersonation_email` is set |
| `accounts.google.com` | OAuth token endpoint for `user` authentication |
| `bigquery.googleapis.com` | BigQuery REST API: jobs, metadata and query submission |
| `bigquerystorage.googleapis.com` | BigQuery Storage APIs: the Read API for result rows and the Write API for bulk ingestion |

`iamcredentials.googleapis.com` is new to service account impersonation. An allow list that already covers the Entra flow will not include it, and the failure appears only after federation has already succeeded.

### SSL inspection and the Storage APIs

`bigquerystorage.googleapis.com` is reached over gRPC, which requires HTTP/2. Proxies that terminate TLS must negotiate ALPN `h2` for that host or the connection is downgraded, and the driver reports:

    Bad gRPC response. Response protocol downgraded to HTTP/1.1.

That message comes from the gRPC client before it inspects the status code, so a proxy block page or a `407 Proxy Authentication Required` surfaces with the same text. Exempting the host from TLS inspection avoids it. The other hosts in the table are plain HTTPS and are unaffected.

On .NET Framework the two legs resolve proxy settings from different places: REST calls follow `WebRequest.DefaultWebProxy`, which reads the system settings, while gRPC uses `WinHttpHandler`, which reads the WinHTTP configuration set by `netsh winhttp`. The two can disagree, so a stale `netsh winhttp` proxy will break result reads while metadata and navigation keep working. `netsh winhttp show proxy` is worth checking when that pattern appears.

## Permissions

The ADBC driver uses the BigQuery Client APIs to communicate with BigQuery. The following actions are performed in the driver and require the calling user to have the specified permissions. For more details on the permissions, or what roles may already have the permissions required, please see the additional references section below.

|Action|Permissions Required
|:----------|:-------------|
|Create Dataset<sup>*+</sup>|bigquery.datasets.create|
|Create Query Job|bigquery.jobs.create|
|Create Read Session|bigquery.readsessions.create<br> bigquery.tables.getData|
|Execute Query|bigquery.jobs.create<br> bigquery.jobs.get<br> bigquery.jobs.list|
|Get Dataset<sup>*</sup>|bigquery.datasets.get|
|Get Job|bigquery.jobs.get|
|Get Query Results|bigquery.jobs.get|
|List Jobs|bigquery.jobs.list|
|Read Rows|bigquery.readsessions.getData|

<sup>
*Only for large result sets<br>
+If a specified dataset does not already exist.
</sup>
<br>
<br>

Some environments may also require:
- [VPC Service Controls](https://cloud.google.com/vpc-service-controls/docs/troubleshooting)
- [Service Usage Consumer](https://cloud.google.com/service-usage/docs/access-control#serviceusage.serviceUsageConsumer) permissions

**Additional References**:
- [BigQuery IAM roles and permissions | Google Cloud](https://cloud.google.com/bigquery/docs/access-control)
- [Running jobs programmatically | BigQuery | Google Cloud](https://cloud.google.com/bigquery/docs/running-jobs)
- [Create datasets | BigQuery | Google Cloud](https://cloud.google.com/bigquery/docs/datasets#required_permissions)
- [Use the BigQuery Storage Read API to read table data |  Google Cloud](https://cloud.google.com/bigquery/docs/reference/storage/#permissions)

## Tracing

### Tracing Exporters

To enable tracing messages to be observed, a tracing exporter needs to be activated.
Use either the environment variable `OTEL_TRACES_EXPORTER` or the parameter `adbc.traces.exporter` to select one of the
supported exporters. The parameter has precedence over the environment variable. The parameter must be set before
the connection is initialized.

The following exporters are supported: `adbcfile`.

| Tracing Parameters | Description | Default Value |
| :---               | :---        | :---          |
| `adbc.traces.exporter` | Exports traces to rotating files in a folder. Supported: `adbcfile` | |
| `adbc.traces.exporter.adbcfile.location` | The location where ADBC file traces will be stored. Must be within the default traces folder (relative paths are resolved under it; external paths, `..` parent directory traversal segments, and symbolic links are rejected). | See [File Exporter](#file-exporter) for `adbcfile` |
| `adbc.traces.exporter.adbcfile.maxtracesizekb` | The maximum size of a single ADBC file trace in kilobytes (valid range: `1`–`10240`). | `1024` |
| `adbc.traces.exporter.adbcfile.maxtracefiles` | The maximum number of ADBC file traces to retain per connection (valid range: `1`–`999`). | `999` |

#### File Exporter

For the `adbcfile` exporter, rotating trace files are written to a folder scoped to each connection instance so active connections do not delete each other's logs; closed connections' trace files in the folder are retained up to 999 files (oldest pruned first). The file names are created with the following pattern:
`AdbcDrivers.BigQuery-<connection-id>-trace-<YYYY-MM-DD-HH-mm-ss-ffffff>-<process-id>.log`.

The folder used depends on the platform.

| Platform | Folder |
| ---      | ---    |
| Windows  | `%LOCALAPPDATA%/Apache.Arrow.Adbc/Traces` |
| macOS    | `$HOME/Library/Application Support/Apache.Arrow.Adbc/Traces` |
| Linux    | `$HOME/.local/share/Apache.Arrow.Adbc/Traces` |

By default, up to 999 files of maximum size 1024 KB are written to
the trace folder.

#### Query Text Tracing

SQL query text (`db.query.text`) is omitted from tracing activities by default so that query literals are not broadcast to process-wide `ActivityListener` subscribers or external OpenTelemetry exporters. To opt in, set the host environment variable `ADBC_BIGQUERY_TRACE_QUERY_TEXT=true`.
