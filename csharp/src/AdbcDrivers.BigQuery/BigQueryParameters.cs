/*
* Copyright (c) 2025 ADBC Drivers Contributors
*
* This file has been modified from its original version, which is
* under the Apache License:
*
* Licensed to the Apache Software Foundation (ASF) under one
* or more contributor license agreements.  See the NOTICE file
* distributed with this work for additional information
* regarding copyright ownership.  The ASF licenses this file
* to you under the Apache License, Version 2.0 (the
* "License"); you may not use this file except in compliance
* with the License.  You may obtain a copy of the License at
*
*    http://www.apache.org/licenses/LICENSE-2.0
*
* Unless required by applicable law or agreed to in writing, software
* distributed under the License is distributed on an "AS IS" BASIS,
* WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
* See the License for the specific language governing permissions and
* limitations under the License.
*/

using System;
using System.Collections.Generic;

namespace AdbcDrivers.BigQuery
{
    /// <summary>
    /// Parameters used for connecting to BigQuery data sources.
    /// </summary>
    internal class BigQueryParameters
    {
        public const string AccessToken = "adbc.bigquery.access_token";
        public const string AllowLargeResults = "adbc.bigquery.allow_large_results";
        public const string AudienceUri = "adbc.bigquery.audience_uri";
        public const string AuthenticationType = "adbc.bigquery.auth_type";
        public const string BillingProjectId = "adbc.bigquery.billing_project_id";
        public const string ClientId = "adbc.bigquery.client_id";
        public const string ClientSecret = "adbc.bigquery.client_secret";
        public const string ClientTimeout = "adbc.bigquery.client.timeout";

        /// <summary>
        /// Optional Google service account to impersonate after the Security Token Service exchange.
        /// </summary>
        public const string ServiceAccountImpersonationEmail = "adbc.bigquery.service_account_impersonation_email";
        public const string EvaluationKind = "adbc.bigquery.multiple_statement.evaluation_kind";
        public const string GetQueryResultsOptionsTimeout = "adbc.bigquery.get_query_results_options.timeout";
        public const string IncludeConstraintsWithGetObjects = "adbc.bigquery.include_constraints_getobjects";
        public const string IncludePublicProjectId = "adbc.bigquery.include_public_project_id";
        public const string CatalogName = "adbc.get_metadata.target_catalog";
        public const string SchemaName = "adbc.get_metadata.target_db_schema";
        public const string TableName = "adbc.get_metadata.target_table";
        public const string JsonCredential = "adbc.bigquery.auth_json_credential";
        public const string LargeDecimalsAsString = "adbc.bigquery.large_decimals_as_string";
        public const string LargeResultsDataset = "adbc.bigquery.large_results_dataset";
        public const string DefaultClientLocation = "adbc.bigquery.default_client_location";
        public const string LargeResultsDestinationTable = "adbc.bigquery.large_results_destination_table";
        public const string MaxFetchConcurrency = "adbc.bigquery.max_fetch_concurrency";
        public const string IngestMaxInFlightBatches = "adbc.bigquery.ingest.max_in_flight_batches";
        public const string IngestGrpcCompression = "adbc.bigquery.ingest.grpc_compression";
        public const string IngestFormat = "adbc.bigquery.ingest.format";
        public const string MaximumRetryAttempts = "adbc.bigquery.maximum_retries";
        public const string ProjectId = "adbc.bigquery.project_id";
        public const string ProxyHost = "adbc.bigquery.proxy_host";
        public const string ProxyPort = "adbc.bigquery.proxy_port";
        public const string ProxyProtocol = "adbc.bigquery.proxy_protocol";
        public const string ProxyUser = "adbc.bigquery.proxy_user";
        public const string ProxyPassword = "adbc.bigquery.proxy_password";
        public const string RefreshToken = "adbc.bigquery.refresh_token";
        public const string RetryDelayMs = "adbc.bigquery.retry_delay_ms";
        public const string Scopes = "adbc.bigquery.scopes";
        public const string StatementIndex = "adbc.bigquery.multiple_statement.statement_index";
        public const string StatementType = "adbc.bigquery.multiple_statement.statement_type";
        public const string UseLastStatement = "adbc.bigquery.multiple_statement.use_last_statement";
        public const string UseLegacySQL = "adbc.bigquery.use_legacy_sql";

        /// <summary>
        /// The Google Cloud universe domain to connect to (e.g. "s3nsapis.fr" for S3NS).
        /// The BigQuery, BigQuery Storage and Security Token Service endpoints are derived from it.
        /// Defaults to "googleapis.com". Only the domains in <see cref="BigQueryConstants.KnownUniverseDomains"/>
        /// are accepted unless <see cref="AllowUnknownUniverseDomain"/> is set.
        /// </summary>
        public const string UniverseDomain = "adbc.bigquery.universe_domain";

        /// <summary>
        /// Set to "true" to accept a <see cref="UniverseDomain"/> that is not a known universe.
        /// </summary>
        public const string AllowUnknownUniverseDomain = "adbc.bigquery.allow_unknown_universe_domain";
        public const string IsMetadataCommand = "adbc.bigquery.statement.is_metadata_command";
        public const string UseJobCreationMode = "adbc.bigquery.statement.use_job_creation_required_mode";
        public const string CustomUserAgent = "adbc.bigquery.custom_user_agent";

        /// <summary>
        /// Overrides the BigQuery REST API endpoint for testing (e.g. "localhost:1234").
        /// Connects over plain HTTP without TLS. Restricted to loopback hosts and mock authentication.
        /// Not for production use.
        /// </summary>
        public const string TestRestEndpoint = "adbc.bigquery.test.rest_endpoint";

        /// <summary>
        /// Overrides the BigQuery Storage gRPC API endpoint for testing (e.g. "localhost:1235").
        /// Connects over plain HTTP/2 without TLS. Restricted to loopback hosts and mock authentication.
        /// Not for production use.
        /// </summary>
        public const string TestStorageEndpoint = "adbc.bigquery.test.storage_endpoint";

        /// <summary>
        /// Indicates whether the driver should create the dataset specified in the
        /// <see cref="LargeResultsDataset"/> parameter if it does not already exist.
        /// </summary>
        public const string CreateLargeResultsDataset = "adbc.bigquery.create_large_results_dataset";

        // these values are safe to log any time
        private static HashSet<string> safeToLog = new HashSet<string>(StringComparer.OrdinalIgnoreCase)
        {
            AllowLargeResults, AuthenticationType, BillingProjectId, ClientId, ClientTimeout, CustomUserAgent, DefaultClientLocation, EvaluationKind, GetQueryResultsOptionsTimeout,
            EvaluationKind, GetQueryResultsOptionsTimeout, IncludeConstraintsWithGetObjects,
            IncludePublicProjectId, LargeDecimalsAsString, CreateLargeResultsDataset, LargeResultsDataset, LargeResultsDestinationTable,
            MaxFetchConcurrency, IngestMaxInFlightBatches, IngestGrpcCompression, IngestFormat, MaximumRetryAttempts, UseJobCreationMode, ProjectId, RetryDelayMs, StatementIndex,
            StatementType, UniverseDomain, AllowUnknownUniverseDomain, UseLastStatement, UseLegacySQL
        };

        public static bool IsSafeToLog(string name)
        {
            if (safeToLog.Contains(name))
                return true;

            return false;
        }
    }

    /// <summary>
    /// Constants used for default parameter values.
    /// </summary>
    internal class BigQueryConstants
    {
        public const int DefaultIngestMaxInFlightBatches = 4;
        public const string GzipCompression = "gzip";
        public const string DefaultIngestGrpcCompression = GzipCompression;
        public const string DefaultIngestFormat = "protobuf";
        public const string UserAuthenticationType = "user";
        public const string EntraIdAuthenticationType = "aad";
        public const string ServiceAccountAuthenticationType = "service";
        public const string MockAuthenticationType = "mock";
        public const string TokenEndpoint = "https://accounts.google.com/o/oauth2/token";
        public const string TreatLargeDecimalAsString = "true";

        // Entra ID / Azure AD constants
        public const string EntraGrantType = "urn:ietf:params:oauth:grant-type:token-exchange";
        public const string EntraRequestedTokenType = "urn:ietf:params:oauth:token-type:access_token";
        public const string EntraIdScope = "https://www.googleapis.com/auth/cloud-platform";

        // Universe domain constants

        /// <summary>
        /// The universe domain of the public Google Cloud. Other universes (e.g. S3NS, "s3nsapis.fr")
        /// expose the same services under their own domain.
        /// </summary>
        public const string DefaultUniverseDomain = "googleapis.com";

        /// <summary>
        /// The universe domains accepted without <see cref="BigQueryParameters.AllowUnknownUniverseDomain"/>.
        /// </summary>
        public static readonly IReadOnlyList<string> KnownUniverseDomains = new[] { DefaultUniverseDomain, "s3nsapis.fr", "googleapis.de" };

        /// <summary>
        /// The Security Token Service endpoint; {0} is the universe domain.
        /// </summary>
        public const string StsTokenEndpointFormat = "https://sts.{0}/v1/token";

        // Workload Identity Federation constants

        /// <summary>
        /// Google requires OIDC/JWT subject tokens from Azure to be presented as a generic JWT.
        /// See https://cloud.google.com/iam/docs/workload-identity-federation-with-other-clouds.
        /// </summary>
        public const string AzureSubjectTokenType = "urn:ietf:params:oauth:token-type:jwt";

        /// <summary>
        /// The IAM Credentials generateAccessToken endpoint; {0} is the escaped service account email.
        /// IAM Credentials stays on googleapis.com in every universe, including S3NS.
        /// </summary>
        public const string ServiceAccountImpersonationUrlFormat = "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/{0}:generateAccessToken";

        // default value per https://pkg.go.dev/cloud.google.com/go/bigquery#section-readme
        public const string DetectProjectId = "*detect-project-id*";

        // Tracing constants
        public const string TraceQueryTextEnvironmentVariable = "ADBC_BIGQUERY_TRACE_QUERY_TEXT";
        public const long MaxAllowedTraceFileSizeKb = 10240;
        public const int MaxAllowedTraceFiles = 999;

        // BigQuery's server-side default for GetQueryResultsOptions.Timeout when not set (null) is 5 minutes.
        // See: https://cloud.google.com/bigquery/docs/reference/rest/v2/jobs/getQueryResults
        public const int DefaultQueryResultsTimeoutSeconds = 300;

        // matches the pattern for odbc, but for adbc
        public const string DefaultLargeDatasetId = "_bqadbc_temp_tables";

        public const string PublicProjectId = "bigquery-public-data";

        // this is what the BigQuery API uses as the default location
        public const string DefaultClientLocation = "US";

        // from https://cloud.google.com/bigquery/docs/locations#locations_and_regions as of Sept 28, 2025
        public static IReadOnlyList<string> ValidLocations = new List<string>()
        {
            //multi-regions
            "US",
            "EU",
            // Americas
            "us-east5",
            "us-south1",
            "us-central1",
            "us-west4",
            "us-west2",
            "northamerica-south1",
            "northamerica-northeast1",
            "us-east4",
            "us-west1",
            "us-west3",
            "southamerica-east1",
            "southamerica-west1",
            "us-east1",
            "northamerica-northeast2",
            // Asia Pacific
            "asia-south2",
            "asia-east2",
            "asia-southeast2",
            "australia-southeast2",
            "asia-south1",
            "asia-northeast2",
            "asia-northeast3",
            "asia-southeast1",
            "australia-southeast1",
            "asia-east1",
            "asia-northeast1",
            // Europe
            "europe-west1",
            "europe-west10",
            "europe-north1",
            "europe-west3",
            "europe-west2",
            "europe-southwest1",
            "europe-west8",
            "europe-west4",
            "europe-west9",
            "europe-north2",
            "europe-west12",
            "europe-central2",
            "europe-west6",
            // Middle East
            "me-central2",
            "me-central1",
            "me-west1",
            // Africa
            "africa-south1"
        };
    }
}
