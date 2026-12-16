---
# Copyright (c) 2025 ADBC Drivers Contributors
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#         http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
{}
---

{{ cross_reference|safe }}
# BigQuery Driver {{ version }}

{{ heading|safe }}

This driver provides access to [BigQuery][bigquery], a data warehouse offered by Google Cloud.

:::{note}
This project is not affiliated with Google.
:::

## Installation

The BigQuery driver can be installed with [dbc](https://docs.columnar.tech/dbc):

```bash
dbc install bigquery
```

## Pre-requisites

Using the BigQuery driver requires some setup before you can connect:

1. Create a [Google Cloud account](http://console.cloud.google.com)
1. Install the [Google Cloud CLI](https://cloud.google.com/cli) (for managing credentials)
1. Authenticate with Google Cloud
    - Run `gcloud auth application-default login`
1. Create, find, or reuse a project and dataset (record these for later)

## Connecting

To connect, replace `my-gcp-project` and `my-gcp-dataset` below with the appropriate values for your situation and run the following:

```python
from adbc_driver_manager import dbapi

conn = dbapi.connect(
    driver="bigquery",
    db_kwargs={
        "adbc.bigquery.sql.project_id": "my-gcp-project",
        "adbc.bigquery.sql.dataset_id": "my-gcp-dataset",
    },
)
```

Note: The example above is for Python using the [adbc-driver-manager](https://pypi.org/project/adbc-driver-manager) package but the process will be similar for other driver managers. See [adbc-quickstarts](https://github.com/columnar-tech/adbc-quickstarts).

The driver supports connecting with individual options or connection strings.

## Connection String Format

BigQuery URI syntax:

```
bigquery://[Host]:[Port]/ProjectID?OAuthType=[AuthValue]&[Key]=[Value]&[Key]=[Value]...
```

The format follows a similar approach to the [Simba BigQuery JDBC Connection String Format](https://storage.googleapis.com/simba-bq-release/jdbc/Simba%20Google%20BigQuery%20JDBC%20Connector%20Install%20and%20Configuration%20Guide_1.6.3.1004.pdf).

Components:

- `Scheme`: `bigquery://` (required)
- `Host`: BigQuery API endpoint (optional, defaults to `bigquery.googleapis.com`)
- `Port`: TCP port (optional, defaults to 443)
- `ProjectID`: Google Cloud Project ID (required)
- `OAuthType`: Authentication type number (optional, defaults to `0`)
  - `0` - Application Default Credentials (default)
  - `1` - Service Account JSON File
  - `2` - Service Account JSON String
  - `3` - User Authentication (OAuth)

:::{note}
Reserved characters in URI elements must be URI-encoded. For example, `@` becomes `%40`.
:::

:::{note}
Overriding the endpoint via the URI will lead to HTTPS always being assumed.
:::

Additional parameters can be provided as options, and some options may also be passed as query parameters. The query parameters supported by the [Simba BigQuery JDBC Connector](https://storage.googleapis.com/simba-bq-release/jdbc/Simba%20Google%20BigQuery%20JDBC%20Connector%20Install%20and%20Configuration%20Guide_1.6.3.1004.pdf) are generally supported. See [Options][#options] below for more information.

:::{note}
The query parameter is case sensitive.
:::

Examples:

- `bigquery:///my-project-123` (uses Application Default Credentials)
- `bigquery://bigquery.googleapis.com/my-project-123?OAuthType=1&AuthCredentials=/path/to/key.json`
- `bigquery:///my-project-123?OAuthType=3&AuthClientId=123.apps.googleusercontent.com&AuthClientSecret=secret&AuthRefreshToken=token`
- `bigquery://bigquery.googleapis.com/my-project-123?OAuthType=0&DatasetId=analytics&Location=US`
- `bigquery:///my-project-123?OAuthType=2&AuthCredentials=%7B%22type%22%3A%22service_account%22...%7D&DatasetId=data_warehouse`

## Feature & Type Support

{{ features|safe }}

### Types

{{ types|safe }}

### Inline Results/Optional Job Creation

BigQuery can optimize queries that have small result sets by combining two features:

- Instead of creating a job, directly execute the query.
- Instead of creating a read session, return the result set in the initial response.

This reduces end-to-end query latency. The driver supports this experimentally by setting the following options:

- `bigquery.query.job_creation_mode` to `optional`
- `bigquery.query.results_format` to `arrow`

If the query result set is too large or the query is not supported, the backend will create a job and the driver will transparently fall back to the normal path. Note these caveats:

- With these options, BigQuery does not tell us the BigQuery result schema:
  - Field metadata (e.g. `BIGQUERY:type`) will not be present.
  - Some data types are not mapped properly. (See "Inline Result" in the types tables above.)
- Similarly, the driver does not get query statistics and schema metadata will be limited.

### Query Statistics

A selection of query statistics and other metadata is supplied in the metadata of the Arrow schema of the result set.

### Partitioned Results

`ExecutePartitions` runs the query, then opens a multi-stream [Storage Read API](https://docs.cloud.google.com/bigquery/docs/reference/storage) session on the destination table. It returns one partition for each stream. A partition does not contain credentials, so any connection can read it with its own credentials.

BigQuery can return fewer streams than the driver asks for. Also, dry runs and bound parameters are not supported. Also see `bigquery.query.partitions.max_streams` and `bigquery.query.partitions.target_rows_per_stream` in [](#query-options) below.

### Storage Write API Support

:::{warning}
This functionality is experimental and is not currently recommended for production.
:::

The BigQuery driver supports using the [Storage Write API](https://docs.cloud.google.com/bigquery/docs/write-api) to ingest data. It can be enabled by setting `bigquery.bulk_ingest.method` (see [](#ingest-options) below).

## Options

### Connection Options

`bigquery.auth_type`
: **Values:** `auth_bigquery`, `json_credential_file`, `json_credential_string`, `anonymous`, `user_authentication`, `access_token`, `app_default_credentials`, `json_credentials`, `oauth_client_ids`. **Default:** `auth_bigquery`. **URI Parameter:** `OAuthType`

  How to authenticate.

`bigquery.auth.access_token`
: **Type:** string. **Default:** (empty)

  If using `access_token` authentication, this is the OAuth 2.0 access token. The driver does not refresh it, so it must stay valid for the life of the connection. Not compatible with impersonation or Storage Write.

`bigquery.auth.credentials`
: **Type:** string. **Default:** (empty) **URI Parameter:** `AuthCredentials`

  If using `json_credential_string` authentication, then this is the JSON blob containing the credentials. If using `json_credential_file`, then it is the path to the credentials file. Credential files must be regular files up to 1 MiB. This option is write-only and cannot be read back via `GetOption`.

`bigquery.auth.credentials_type`
: **Values:** `service_account`, `authorized_user`, `impersonated_service_account`, `external_account`. **Default:** `service_account`

  If using `json_credential_string` or `json_credential_file` authentication, this is the expected `"type"` of the JSON credentials. The type is not detected automatically, and connecting fails if the `"type"` field in the JSON does not match, so set this option to use anything other than a service account key. It has no URI parameter; pass it as an option alongside the URI. For `impersonated_service_account`, the nested `source_credentials` must be `service_account` or `authorized_user`.

  The driver checks only the credential type, not the URLs, `universe_domain`, or `credential_source` inside the JSON. Applications that accept connection options or credential files from external sources should limit which `bigquery.auth_type` and `bigquery.auth.credentials_type` values they allow (for example, not `json_credential_file` or `external_account`) and follow [Google Cloud's guidance on externally sourced credentials](https://cloud.google.com/docs/authentication/external/externally-sourced-credentials).

`bigquery.auth.client_id`
: **Type:** string. **Default:** (empty) **URI Parameter:** `AuthClientId`

  If using OAuth user authentication, this is the OAuth client ID.

`bigquery.auth.client_secret`
: **Type:** string. **Default:** (empty) **URI Parameter:** `AuthClientSecret`

  If using OAuth user authentication, this is the OAuth client secret. This option is write-only and cannot be read back via `GetOption`.

`bigquery.auth.quota_project`
: **Type:** string. **Default:** (empty) **URI Parameter:** `QuotaProject`

  The project to use for quota.

`bigquery.auth.refresh_token`
: **Type:** string. **Default:** (empty) **URI Parameter:** `AuthRefreshToken`

  If using OAuth user authentication, this is the OAuth refresh token. This option is write-only and cannot be read back via `GetOption`.

`bigquery.dataset_id`
: **Type:** string. **Default:** (empty) **URI Parameter:** `DatasetId`

  The dataset to connect to.

`bigquery.endpoint`
: **Type:** string. **Default:** (empty)

  Override the location of the API endpoint for BigQuery; this can be used to connect to an emulator instead. It should be `http://host:port`.

`bigquery.impersonate.delegates`
: **Type:** string (comma-separated list). **Default:** (empty) **URI Parameter:** `ImpersonateDelegates`

  The service account email addresses in the delegation chain. Each service account must have roles/iam.serviceAccountTokenCreator for the next service account in the chain.

`bigquery.impersonate.lifetime`
: **Type:** string (Go duration string, e.g. `300ms`). **Default:** (empty) **URI Parameter:** `ImpersonateLifetime`

  The amount of time until the impersonated token expires.

`bigquery.impersonate.scopes`
: **Type:** string (comma-separated list). **Default:** (empty) **URI Parameter:** `ImpersonateScopes`

  The scopes that the impersonated credential should have.

`bigquery.impersonate.subject`
: **Type:** string. **Default:** (empty)

  The user to impersonate through domain-wide delegation of `bigquery.impersonate.target_principal`. This option needs `bigquery.impersonate.target_principal`. The base credential is Application Default Credentials.

`bigquery.impersonate.target_principal`
: **Type:** string. **Default:** (empty) **URI Parameter:** `ImpersonateTargetPrincipal`

  The principal to impersonate.

`bigquery.location`
:**Type:** string. **Default:** (none)  **URI Parameter:** `Location`

  The project location.

`bigquery.project_id`
: **Type:** string.

  The project to connect to.

`bigquery.storage_endpoint`
: **Type:** string. **Default:** (empty)

  Override the location of the gRPC API endpoint for BigQuery Storage; this can be used to connect to an emulator instead. It should be a `host:port`. Connections to this endpoint use TLS unless `bigquery.auth_type` is `anonymous`.

`bigquery.user_agent`
: **Type:** string. **Default:** (empty)

  Additional user agent text, such as `my-app/1.0`, appended to the user agent (`Google-BigQuery-ADBC-Go/<version>`).

### Ingest Options

`bigquery.bulk_ingest.compression`
: **Values:** `none`, `lz4`, `zstd`. **Default:** `none`

  When using the Storage Write API to ingest data, what kind of compression (if any) to apply to the Arrow data.

  Can also be set on initial connection.

`bigquery.bulk_ingest.method`
: **Values:** `load`, `storage_write`. **Default:** `load`

  How to ingest data.

  - `load`: [run a batch load](https://docs.cloud.google.com/bigquery/docs/batch-loading-data)
  - `storage_write`: (**experimental**) use the [Storage Write API](https://docs.cloud.google.com/bigquery/docs/write-api)

  Can also be set on initial connection.

### Metadata Options

`bigquery.skip_hidden_datasets`
: **Type:** boolean. **Default:** `false`

  Leave hidden datasets, whose name starts with an underscore, out of `GetObjects`.

  Can also be set on initial connection.

`bigquery.skip_query_result_tables`
: **Type:** boolean. **Default:** `false`

  Leave the tables of cached query results out of `GetObjects`: tables whose name starts with `anon`, inside hidden datasets whose name consists of an underscore and 40 hex digits. Tables in other hidden datasets are kept.

  Can also be set on initial connection.

### Query Options

`bigquery.query.allow_large_results`
: **Type:** boolean. **Default:** false

  Allow arbitrarily large query results, at the cost of query performance (even if the result set is not large). For more information, see the [BigQuery documentation](https://cloud.google.com/bigquery/querying-data#largequeryresults).

`bigquery.query.arrow_serialization_options.buffer_compression`
: **Values:** `lz4`, `zstd`. **Default:** (empty string)

  When `bigquery.query.results_format` is `arrow`, the codec (if any) to use for Arrow IPC compression.

`bigquery.query.create_disposition`
: **Values:** `CREATE_IF_NEEDED`, `CREATE_NEVER`. **Default:** `CREATE_IF_NEEDED`

  Control when to create the destination table.

`bigquery.query.create_session`
: **Type:** boolean. **Default:** false

  Create a new session.

`bigquery.query.default_dataset_id`
: **Type:** string. **Default:** the current schema of the connection

  The dataset in which to locate unqualified table names.

  This is more easily accessible through ADBC's current schema option.

`bigquery.query.default_project_id`
: **Type:** string. **Default:** the current catalog of the connection

  The project in which to locate unqualified table names.

  This is more easily accessible through ADBC's current catalog option.

`bigquery.query.destination_table`
: **Type:** string. **Default:** create a temporary table

  The destination table for query results. If empty (the default), query results will be written to a temporary table.

`bigquery.query.disable_flattened_results`
: **Type:** boolean. **Default:** false

  Whether to flatten nested data. While the driver passes through this option to the BigQuery API, it is not relevant as the driver fetches results in Arrow format (which naturally supports nested data).

`bigquery.query.disable_query_cache`
: **Type:** boolean. **Default:** false

  Disable fetching results from the query cache. For more information, see the [BigQuery documentation](https://cloud.google.com/bigquery/querying-data#querycaching).

`bigquery.query.dry_run`
: **Type:** boolean. **Default:** false

  Do not run the query, but return the result set schema and other query metadata.

  This is more easily accessible through ADBC's ExecuteSchema.

`bigquery.query.job_creation_mode`
: **Values:** `required`, `optional`. **Default:** `required`

  Whether to enable a fast-path that allows BigQuery to skip creating a job in some cases. For small result sets, this can lead to lower end-to-end query time. The default is to always create a job.

  See: "Inline Result" in the type mapping table.

`bigquery.query.job_timeout`
: **Type:** integer. **Default:** 0

  If nonzero, request that BigQuery apply a best-effort timeout (in milliseconds) to the job. BigQuery considers this option experimental, and it may be removed without notice.

`bigquery.query.max_billing_tier`
: **Type:** integer. **Default:** 0 (use the project default)

  The maximum billing tier for this query. Queries that use resources beyond this tier will fail.

`bigquery.query.max_bytes_billed`
: **Type:** integer. **Default:** 0 (use the project default)

  Limit the number of bytes that can be filled for this job. Queries that would exceed this limit will fail without incurring a charge.

`bigquery.query.parameter_mode`
: **Values:** `named`, `positional`. **Default:** `positional`

  Whether the query uses positional (`?`) or named (`@p`) parameters. A query cannot mix both kinds.

`bigquery.query.partitions.max_streams`
: **Type:** integer. **Default:** 4

  The number of Storage Read API streams that `ExecutePartitions` asks for.

`bigquery.query.partitions.target_rows_per_stream`
: **Type:** integer. **Default:** 0 (always ask for `bigquery.query.partitions.max_streams` streams)

  If positive, `ExecutePartitions` asks for about one stream for each this many rows of the result, up to `bigquery.query.partitions.max_streams` streams.

`bigquery.query.prefetch_concurrency`
: **Type:** integer (>= 1). **Default:** 10

  This option currently has no effect. Values less than 1 are rejected with `INVALID_ARGUMENT`.

`bigquery.query.priority`
: **Values:** `BATCH`, `INTERACTIVE`. **Default:** `INTERACTIVE`

  The priority with which to schedule the query. For more information, see the [BigQuery documentation](https://cloud.google.com/bigquery/querying-data#batchqueries).

`bigquery.query.result_buffer_size`
: **Type:** integer (1 to 1048576). **Default:** 200

  The maximum number of Arrow record batches to buffer in memory. Must be between 1 and 1048576 (inclusive); values outside this range are rejected with `INVALID_ARGUMENT`.

`bigquery.query.results_format`
: **Values:** `arrow`, `struct_encoding`, `QUERY_RESULTS_FORMAT_UNSPECIFIED` (case-insensitive). **Default:** `arrow`

  When `bigquery.query.job_creation_mode` is `optional`, the format of query result data.

  :::{note}
  `arrow` is in Beta on the BigQuery side and requires Google to enable this feature on your Google Cloud project.
  :::

`bigquery.query.use_legacy_sql`
: **Type:** boolean. **Default:** false

  Use BigQuery's [legacy SQL dialect](https://docs.cloud.google.com/bigquery/docs/reference/legacy-sql), which is not recommended.

`bigquery.query.write_disposition`
: **Values:** `WRITE_APPEND`, `WRITE_TRUNCATE`, `WRITE_TRUNCATE_DATA`, `WRITE_EMPTY`. **Default:** `WRITE_EMPTY`

  What to do about existing data in the target table.

  - `WRITE_APPEND`: upon successful completion of the job, atomically append to the existing table
  - `WRITE_TRUNCATE`: upon successful completion of the job, atomically overwrite existing data
  - `WRITE_TRUNCATE_DATA`: overwrite the data, but keep existing constraints and schema
  - `WRITE_EMPTY`: fail if the destination table already contains data

## Previous Versions

To see documentation for previous versions of this driver, see the following:

- [v1.11.0](./v1.11.0.md)
- [v1.10.0](./v1.10.0.md)
- [v1.0.0](./v1.0.0.md)

{{ footnotes|safe }}

[bigquery]: https://cloud.google.com/bigquery/
