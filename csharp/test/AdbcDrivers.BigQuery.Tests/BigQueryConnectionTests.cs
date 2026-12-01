/*
* Copyright (c) 2025 ADBC Drivers Contributors
*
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

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Net.Http.Headers;
using System.Reflection;
using System.Security.Cryptography;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
#if NET8_0_OR_GREATER
using AdbcDrivers.BigQuery.MockServer;
#endif
using Apache.Arrow.Adbc;
using Apache.Arrow.Adbc.Telemetry.Traces.Listeners;
using Apache.Arrow.Adbc.Tracing;
using Google.Api.Gax.Grpc;
using Google.Apis.Auth.OAuth2;
using Google.Cloud.BigQuery.Storage.V1;
using Google.Cloud.BigQuery.V2;
using Grpc.Core;
using Xunit;

namespace AdbcDrivers.BigQuery.Tests
{
    /// <summary>
    /// Unit tests for BigQueryConnection configuration parsing.
    /// Note: Tests that call Open() require valid Google Cloud credentials and are located in integration tests.
    /// These tests focus on configuration parsing in the constructor.
    /// </summary>
    public class BigQueryConnectionTests
    {
        #region Retry Configuration Tests

        [Fact]
        public void Constructor_SetsMaxRetryAttempts_WhenValidValueProvided()
        {
            // Arrange
            var properties = CreateBaseProperties();
            properties["adbc.bigquery.maximum_retries"] = "10";

            // Act
            var connection = new BigQueryConnection(properties);

            // Assert
            var maxRetryAttempts = GetPrivateProperty<int>(connection, "MaxRetryAttempts");
            Assert.Equal(10, maxRetryAttempts);
        }

        [Fact]
        public void Constructor_UsesDefaultMaxRetryAttempts_WhenNotProvided()
        {
            // Arrange
            var properties = CreateBaseProperties();
            // Note: MaximumRetryAttempts is intentionally not set

            // Act
            var connection = new BigQueryConnection(properties);

            // Assert
            var maxRetryAttempts = GetPrivateProperty<int>(connection, "MaxRetryAttempts");
            Assert.Equal(5, maxRetryAttempts); // Default is 5
        }

        [Fact]
        public void Constructor_SetsRetryDelayMs_WhenValidValueProvided()
        {
            // Arrange
            var properties = CreateBaseProperties();
            properties["adbc.bigquery.retry_delay_ms"] = "500";

            // Act
            var connection = new BigQueryConnection(properties);

            // Assert
            var retryDelayMs = GetPrivateProperty<int>(connection, "RetryDelayMs");
            Assert.Equal(500, retryDelayMs);
        }

        [Fact]
        public void Constructor_UsesDefaultRetryDelayMs_WhenNotProvided()
        {
            // Arrange
            var properties = CreateBaseProperties();
            // Note: RetryDelayMs is intentionally not set

            // Act
            var connection = new BigQueryConnection(properties);

            // Assert
            var retryDelayMs = GetPrivateProperty<int>(connection, "RetryDelayMs");
            Assert.Equal(200, retryDelayMs); // Default is 200
        }

        [Theory]
        [InlineData("-1")]  // Negative value
        [InlineData("abc")] // Invalid string
        public void Constructor_ThrowsArgumentException_WhenInvalidMaxRetryAttemptsProvided(string invalidValue)
        {
            // Arrange
            var properties = CreateBaseProperties();
            properties["adbc.bigquery.maximum_retries"] = invalidValue;

            // Act & Assert
            Assert.Throws<ArgumentException>(() => new BigQueryConnection(properties));
        }

        [Fact]
        public void Constructor_SetsZeroMaxRetryAttempts_WhenZeroProvided()
        {
            // Arrange
            // Zero is a valid value (no retries)
            var properties = CreateBaseProperties();
            properties["adbc.bigquery.maximum_retries"] = "0";

            // Act
            var connection = new BigQueryConnection(properties);

            // Assert
            var maxRetryAttempts = GetPrivateProperty<int>(connection, "MaxRetryAttempts");
            Assert.Equal(0, maxRetryAttempts);
        }

        [Theory]
        [InlineData("-1")]  // Negative value
        [InlineData("abc")] // Invalid string
        public void Constructor_ThrowsArgumentException_WhenInvalidRetryDelayMsProvided(string invalidValue)
        {
            // Arrange
            var properties = CreateBaseProperties();
            properties["adbc.bigquery.retry_delay_ms"] = invalidValue;

            // Act & Assert
            Assert.Throws<ArgumentException>(() => new BigQueryConnection(properties));
        }

        [Fact]
        public void Constructor_SetsZeroRetryDelayMs_WhenZeroProvided()
        {
            // Arrange
            // Zero is a valid value (no delay between retries)
            var properties = CreateBaseProperties();
            properties["adbc.bigquery.retry_delay_ms"] = "0";

            // Act
            var connection = new BigQueryConnection(properties);

            // Assert
            var retryDelayMs = GetPrivateProperty<int>(connection, "RetryDelayMs");
            Assert.Equal(0, retryDelayMs);
        }

        #endregion

        #region Timeout Configuration Tests

        [Fact]
        public void Constructor_ParsesQueryResultsTimeout_WhenValidValueProvided()
        {
            // Arrange
            var properties = CreateBaseProperties();
            properties["adbc.bigquery.get_query_results_options.timeout"] = "60";

            // Act
            var connection = new BigQueryConnection(properties);

            // Assert
            var timeout = GetPrivateProperty<TimeSpan?>(connection, "QueryResultsTimeout");
            Assert.NotNull(timeout);
            Assert.Equal(TimeSpan.FromSeconds(60), timeout.Value);
        }

        [Fact]
        public void Constructor_ParsesClientTimeout_WhenValidValueProvided()
        {
            // Arrange
            var properties = CreateBaseProperties();
            properties["adbc.bigquery.client.timeout"] = "120";

            // Act
            var connection = new BigQueryConnection(properties);

            // Assert
            var timeout = GetPrivateProperty<TimeSpan?>(connection, "ClientTimeout");
            Assert.NotNull(timeout);
            Assert.Equal(TimeSpan.FromSeconds(120), timeout.Value);
        }

        [Fact]
        public void Constructor_ParsesBothTimeoutProperties_WhenProvided()
        {
            // Arrange
            var properties = CreateBaseProperties();
            properties["adbc.bigquery.get_query_results_options.timeout"] = "60";
            properties["adbc.bigquery.client.timeout"] = "120";

            // Act
            var connection = new BigQueryConnection(properties);

            // Assert
            var queryResultsTimeout = GetPrivateProperty<TimeSpan?>(connection, "QueryResultsTimeout");
            Assert.NotNull(queryResultsTimeout);
            Assert.Equal(TimeSpan.FromSeconds(60), queryResultsTimeout.Value);

            var clientTimeout = GetPrivateProperty<TimeSpan?>(connection, "ClientTimeout");
            Assert.NotNull(clientTimeout);
            Assert.Equal(TimeSpan.FromSeconds(120), clientTimeout.Value);
        }

        [Fact]
        public void Constructor_LeavesTimeoutsNull_WhenNotProvided()
        {
            // Arrange
            var properties = CreateBaseProperties();

            // Act
            var connection = new BigQueryConnection(properties);

            // Assert
            var queryResultsTimeout = GetPrivateProperty<TimeSpan?>(connection, "QueryResultsTimeout");
            Assert.Null(queryResultsTimeout);

            var clientTimeout = GetPrivateProperty<TimeSpan?>(connection, "ClientTimeout");
            Assert.Null(clientTimeout);
        }

        [Theory]
        [InlineData("0")]
        [InlineData("-1")]
        [InlineData("abc")]
        [InlineData("")]
        public void Constructor_ThrowsArgumentException_WhenInvalidGetQueryResultsOptionsTimeoutProvided(string invalidValue)
        {
            // Arrange
            var properties = CreateBaseProperties();
            properties["adbc.bigquery.get_query_results_options.timeout"] = invalidValue;

            // Act & Assert
            Assert.Throws<ArgumentException>(() => new BigQueryConnection(properties));
        }

        [Theory]
        [InlineData("0")]
        [InlineData("-1")]
        [InlineData("abc")]
        [InlineData("")]
        public void Constructor_ThrowsArgumentException_WhenInvalidClientTimeoutProvided(string invalidValue)
        {
            // Arrange
            var properties = CreateBaseProperties();
            properties["adbc.bigquery.client.timeout"] = invalidValue;

            // Act & Assert
            Assert.Throws<ArgumentException>(() => new BigQueryConnection(properties));
        }

        #endregion

        #region CalculateClientTimeout Tests
        // These tests verify the timeout adjustment logic using the internal CalculateClientTimeout() method

        [Fact]
        public void CalculateClientTimeout_AdjustsClientTimeout_WhenLessThanQueryResultsTimeoutPlus30()
        {
            // Arrange
            // GetQueryResultsOptionsTimeout = 60 seconds
            // ClientTimeout = 70 seconds (less than 60 + 30 = 90)
            // Expected: ClientTimeout should be adjusted to 90 seconds
            var properties = CreateBaseProperties();
            properties["adbc.bigquery.get_query_results_options.timeout"] = "60";
            properties["adbc.bigquery.client.timeout"] = "70";

            var connection = new BigQueryConnection(properties);

            // Act
            var effectiveTimeout = connection.CalculateClientTimeout();

            // Assert
            Assert.NotNull(effectiveTimeout);
            Assert.Equal(TimeSpan.FromSeconds(90), effectiveTimeout.Value);
        }

        [Fact]
        public void CalculateClientTimeout_DoesNotAdjust_WhenClientTimeoutGreaterThanQueryResultsTimeoutPlus30()
        {
            // Arrange
            // GetQueryResultsOptionsTimeout = 60 seconds
            // ClientTimeout = 120 seconds (greater than 60 + 30 = 90)
            // Expected: ClientTimeout should remain 120 seconds
            var properties = CreateBaseProperties();
            properties["adbc.bigquery.get_query_results_options.timeout"] = "60";
            properties["adbc.bigquery.client.timeout"] = "120";

            var connection = new BigQueryConnection(properties);

            // Act
            var effectiveTimeout = connection.CalculateClientTimeout();

            // Assert
            Assert.NotNull(effectiveTimeout);
            Assert.Equal(TimeSpan.FromSeconds(120), effectiveTimeout.Value);
        }

        [Fact]
        public void CalculateClientTimeout_SetsAutomatically_WhenOnlyQueryResultsTimeoutProvided()
        {
            // Arrange
            // GetQueryResultsOptionsTimeout = 60 seconds
            // ClientTimeout = not set
            // Expected: ClientTimeout should be automatically set to 60 + 30 = 90 seconds
            var properties = CreateBaseProperties();
            properties["adbc.bigquery.get_query_results_options.timeout"] = "60";
            // Note: ClientTimeout is intentionally not set

            var connection = new BigQueryConnection(properties);

            // Act
            var effectiveTimeout = connection.CalculateClientTimeout();

            // Assert
            Assert.NotNull(effectiveTimeout);
            Assert.Equal(TimeSpan.FromSeconds(90), effectiveTimeout.Value);
        }

        [Fact]
        public void CalculateClientTimeout_AdjustsClientTimeout_WhenQueryResultsTimeoutNotSetAndClientTimeoutBelowDefault()
        {
            // Arrange
            // GetQueryResultsOptionsTimeout = not set (BigQuery default is 300 seconds)
            // ClientTimeout = 45 seconds (less than 300 + 30 = 330)
            // Expected: ClientTimeout should be adjusted to 330 seconds
            var properties = CreateBaseProperties();
            properties["adbc.bigquery.client.timeout"] = "45";
            // Note: GetQueryResultsOptionsTimeout is intentionally not set

            var connection = new BigQueryConnection(properties);

            // Act
            var effectiveTimeout = connection.CalculateClientTimeout();

            // Assert
            Assert.NotNull(effectiveTimeout);
            Assert.Equal(TimeSpan.FromSeconds(330), effectiveTimeout.Value);
        }

        [Fact]
        public void CalculateClientTimeout_UsesClientTimeoutAsIs_WhenQueryResultsTimeoutNotSetAndClientTimeoutAboveDefault()
        {
            // Arrange
            // GetQueryResultsOptionsTimeout = not set (BigQuery default is 300 seconds)
            // ClientTimeout = 600 seconds (greater than 300 + 30 = 330)
            // Expected: ClientTimeout should remain 600 seconds
            var properties = CreateBaseProperties();
            properties["adbc.bigquery.client.timeout"] = "600";
            // Note: GetQueryResultsOptionsTimeout is intentionally not set

            var connection = new BigQueryConnection(properties);

            // Act
            var effectiveTimeout = connection.CalculateClientTimeout();

            // Assert
            Assert.NotNull(effectiveTimeout);
            Assert.Equal(TimeSpan.FromSeconds(600), effectiveTimeout.Value);
        }

        [Fact]
        public void CalculateClientTimeout_ReturnsNull_WhenNeitherTimeoutProvided()
        {
            // Arrange
            // Neither GetQueryResultsOptionsTimeout nor ClientTimeout is set
            // Expected: null timeout (uses default HttpClient behavior)
            var properties = CreateBaseProperties();
            // Note: Neither timeout is set

            var connection = new BigQueryConnection(properties);

            // Act
            var effectiveTimeout = connection.CalculateClientTimeout();

            // Assert
            Assert.Null(effectiveTimeout);
        }

        [Theory]
        [InlineData("0", "50")]   // QueryResultsTimeout = 0 (invalid)
        [InlineData("-1", "50")]  // QueryResultsTimeout = -1 (invalid)
        [InlineData("abc", "50")] // QueryResultsTimeout = invalid string
        public void Constructor_ThrowsArgumentException_WhenQueryResultsTimeoutInvalid(string queryResultsTimeout, string clientTimeout)
        {
            // Arrange
            var properties = CreateBaseProperties();
            properties["adbc.bigquery.get_query_results_options.timeout"] = queryResultsTimeout;
            properties["adbc.bigquery.client.timeout"] = clientTimeout;

            // Act & Assert
            Assert.Throws<ArgumentException>(() => new BigQueryConnection(properties));
        }

        [Theory]
        [InlineData("60", "0")]    // ClientTimeout = 0 (invalid)
        [InlineData("60", "-1")]   // ClientTimeout = -1 (invalid)
        [InlineData("60", "abc")]  // ClientTimeout = invalid string
        public void Constructor_ThrowsArgumentException_WhenClientTimeoutInvalid(string queryResultsTimeout, string clientTimeout)
        {
            // Arrange
            var properties = CreateBaseProperties();
            properties["adbc.bigquery.get_query_results_options.timeout"] = queryResultsTimeout;
            properties["adbc.bigquery.client.timeout"] = clientTimeout;

            // Act & Assert
            Assert.Throws<ArgumentException>(() => new BigQueryConnection(properties));
        }

        [Fact]
        public void CalculateClientTimeout_DoesNotAdjust_WhenClientTimeoutExactlyAtMinimum()
        {
            // Arrange
            // GetQueryResultsOptionsTimeout = 60 seconds
            // ClientTimeout = 90 seconds (exactly 60 + 30)
            // Expected: ClientTimeout should remain 90 seconds (no adjustment needed)
            var properties = CreateBaseProperties();
            properties["adbc.bigquery.get_query_results_options.timeout"] = "60";
            properties["adbc.bigquery.client.timeout"] = "90";

            var connection = new BigQueryConnection(properties);

            // Act
            var effectiveTimeout = connection.CalculateClientTimeout();

            // Assert
            Assert.NotNull(effectiveTimeout);
            Assert.Equal(TimeSpan.FromSeconds(90), effectiveTimeout.Value);
        }

        [Fact]
        public void CalculateClientTimeout_AdjustsCorrectly_WithLargeQueryResultsTimeout()
        {
            // Arrange
            // GetQueryResultsOptionsTimeout = 300 seconds (5 minutes)
            // ClientTimeout = 100 seconds (less than 300 + 30 = 330)
            // Expected: ClientTimeout should be adjusted to 330 seconds
            var properties = CreateBaseProperties();
            properties["adbc.bigquery.get_query_results_options.timeout"] = "300";
            properties["adbc.bigquery.client.timeout"] = "100";

            var connection = new BigQueryConnection(properties);

            // Act
            var effectiveTimeout = connection.CalculateClientTimeout();

            // Assert
            Assert.NotNull(effectiveTimeout);
            Assert.Equal(TimeSpan.FromSeconds(330), effectiveTimeout.Value);
        }

        #endregion

        #region LargeDecimalsAsString Configuration Tests

        [Fact]
        public void Constructor_SetsLargeDecimalsAsString_WhenTrueProvided()
        {
            // Arrange
            var properties = CreateBaseProperties();
            properties["adbc.bigquery.large_decimals_as_string"] = "true";

            // Act
            var connection = new BigQueryConnection(properties);

            // Assert
            var propsValue = GetPropertiesDictionary(connection);
            Assert.True(propsValue.TryGetValue("adbc.bigquery.large_decimals_as_string", out string? value));
            Assert.Equal("True", value);
        }

        [Fact]
        public void Constructor_SetsLargeDecimalsAsString_WhenFalseProvided()
        {
            // Arrange
            var properties = CreateBaseProperties();
            properties["adbc.bigquery.large_decimals_as_string"] = "false";

            // Act
            var connection = new BigQueryConnection(properties);

            // Assert
            var propsValue = GetPropertiesDictionary(connection);
            Assert.True(propsValue.TryGetValue("adbc.bigquery.large_decimals_as_string", out string? value));
            Assert.Equal("False", value);
        }

        [Fact]
        public void Constructor_UsesDefaultLargeDecimalsAsString_WhenNotProvided()
        {
            // Arrange
            var properties = CreateBaseProperties();
            // Note: LargeDecimalsAsString is intentionally not set

            // Act
            var connection = new BigQueryConnection(properties);

            // Assert - should default to "true" (BigQueryConstants.TreatLargeDecimalAsString)
            var propsValue = GetPropertiesDictionary(connection);
            Assert.True(propsValue.TryGetValue("adbc.bigquery.large_decimals_as_string", out string? value));
            // Default is "true" based on BigQueryConstants.TreatLargeDecimalAsString
            Assert.Equal("true", value);
        }

        [Theory]
        [InlineData("abc")]
        [InlineData("123")]
        [InlineData("")]
        public void Constructor_ThrowsArgumentException_WhenInvalidLargeDecimalsAsStringProvided(string invalidValue)
        {
            // Arrange
            var properties = CreateBaseProperties();
            properties["adbc.bigquery.large_decimals_as_string"] = invalidValue;

            // Act & Assert
            Assert.Throws<ArgumentException>(() => new BigQueryConnection(properties));
        }

        [Theory]
        [InlineData("invalid-region")]
        [InlineData("abc")]
        [InlineData("")]
        public void Constructor_ThrowsArgumentException_WhenInvalidDefaultClientLocationProvided(string invalidValue)
        {
            // Arrange
            var properties = CreateBaseProperties();
            properties["adbc.bigquery.default_client_location"] = invalidValue;

            // Act & Assert
            Assert.Throws<ArgumentException>(() => new BigQueryConnection(properties));
        }

        [Theory]
        [InlineData("US")]
        [InlineData("EU")]
        [InlineData("us-east1")]
        public void Constructor_SetsDefaultClientLocation_WhenValidLocationProvided(string validLocation)
        {
            // Arrange
            var properties = CreateBaseProperties();
            properties["adbc.bigquery.default_client_location"] = validLocation;

            // Act
            var connection = new BigQueryConnection(properties);

            // Assert
            var location = GetPrivateProperty<string>(connection, "DefaultClientLocation");
            Assert.Equal(validLocation, location);
        }

        [Fact]
        public void Constructor_SetsDriverUserAgent_WhenCustomUserAgentProvided()
        {
            // Arrange
            var properties = CreateBaseProperties();
            properties["adbc.bigquery.custom_user_agent"] = "MyCustomApp/2.0";

            // Act
            var connection = new BigQueryConnection(properties);

            // Assert
            Assert.Equal($"Google-BigQuery-ADBC-CSharp/{BigQueryUtils.GetDriverVersion()} MyCustomApp/2.0", connection.DriverUserAgent);
        }

        [Fact]
        public void Constructor_UsesDefaultDriverUserAgent_WhenCustomUserAgentNotProvided()
        {
            // Arrange
            var properties = CreateBaseProperties();

            // Act
            var connection = new BigQueryConnection(properties);

            // Assert
            Assert.Equal($"Google-BigQuery-ADBC-CSharp/{BigQueryUtils.GetDriverVersion()}", connection.DriverUserAgent);
        }

        #endregion

        #region Service Account Impersonation Validation Tests

        [Theory]
        [InlineData(BigQueryConstants.ServiceAccountAuthenticationType, "low-priv@test-project.iam.gserviceaccount.com")]
        [InlineData(BigQueryConstants.UserAuthenticationType, "low-priv@test-project.iam.gserviceaccount.com")]
        [InlineData(BigQueryConstants.MockAuthenticationType, "low-priv@test-project.iam.gserviceaccount.com")]
        [InlineData(BigQueryConstants.ServiceAccountAuthenticationType, "   ")]
        [InlineData(BigQueryConstants.UserAuthenticationType, "   ")]
        public void SetCredential_RejectsServiceAccountImpersonation_ForNonEntraAuthTypes(
            string authType,
            string impersonationEmail)
        {
            var properties = new Dictionary<string, string>
            {
                [BigQueryParameters.AuthenticationType] = authType,
                [BigQueryParameters.ProjectId] = "test-project",
                [BigQueryParameters.ServiceAccountImpersonationEmail] = impersonationEmail,
            };

            if (authType == BigQueryConstants.UserAuthenticationType)
            {
                properties[BigQueryParameters.ClientId] = "test-client-id";
                properties[BigQueryParameters.ClientSecret] = "test-client-secret";
                properties[BigQueryParameters.RefreshToken] = "test-refresh-token";
            }
            else if (authType == BigQueryConstants.ServiceAccountAuthenticationType)
            {
                properties[BigQueryParameters.JsonCredential] = "{}";
            }

            using var connection = new BigQueryConnection(properties);

            ArgumentException ex = Assert.Throws<ArgumentException>(() => connection.SetCredential());
            Assert.Contains(BigQueryParameters.ServiceAccountImpersonationEmail, ex.Message);
            Assert.Contains(BigQueryConstants.EntraIdAuthenticationType, ex.Message);
            Assert.Null(connection.Credential);
        }

        [Fact]
        public void SetCredential_AllowsEmptyImpersonationEmail_ForNonEntraAuthTypes()
        {
            var properties = new Dictionary<string, string>
            {
                [BigQueryParameters.AuthenticationType] = BigQueryConstants.MockAuthenticationType,
                [BigQueryParameters.ProjectId] = "test-project",
                [BigQueryParameters.ServiceAccountImpersonationEmail] = string.Empty,
            };

            using var connection = new BigQueryConnection(properties);
            connection.SetCredential();

            Assert.NotNull(connection.Credential);
        }

        #endregion

        #region Service Account JSON Validation Tests

        [Fact]
        public void SetCredential_ServiceAccount_RejectsExternalAccountFileSource()
        {
            string externalAccountJson = JsonSerializer.Serialize(new
            {
                type = "external_account",
                audience = "//iam.googleapis.com/projects/1/locations/global/workloadIdentityPools/p/providers/pr",
                subject_token_type = "urn:ietf:params:oauth:token-type:jwt",
                token_url = "https://127.0.0.1:8443/sts",
                credential_source = new { file = "/etc/hostname" },
            });

            var properties = CreateBaseProperties();
            properties[BigQueryParameters.JsonCredential] = externalAccountJson;

            using var connection = new BigQueryConnection(properties);

            ArgumentException ex = Assert.Throws<ArgumentException>(() => connection.SetCredential());
            Assert.Contains("service_account", ex.Message);
            Assert.Null(connection.Credential);
        }

        [Fact]
        public void SetCredential_ServiceAccount_RejectsExternalAccountUrlSource()
        {
            string externalAccountJson = JsonSerializer.Serialize(new
            {
                type = "external_account",
                audience = "//iam.googleapis.com/projects/1/locations/global/workloadIdentityPools/p/providers/pr",
                subject_token_type = "urn:ietf:params:oauth:token-type:jwt",
                token_url = "https://127.0.0.1:8443/sts",
                credential_source = new
                {
                    url = "http://169.254.169.254/computeMetadata/v1/instance/service-accounts/default/token",
                    headers = new Dictionary<string, string> { ["Metadata-Flavor"] = "Google" },
                },
            });

            var properties = CreateBaseProperties();
            properties[BigQueryParameters.JsonCredential] = externalAccountJson;

            using var connection = new BigQueryConnection(properties);

            Assert.Throws<ArgumentException>(() => connection.SetCredential());
            Assert.Null(connection.Credential);
        }

        [Fact]
        public void SetCredential_ServiceAccount_RejectsExternalAccountAwsSource()
        {
            string externalAccountJson = JsonSerializer.Serialize(new
            {
                type = "external_account",
                audience = "//iam.googleapis.com/projects/1/locations/global/workloadIdentityPools/p/providers/pr",
                subject_token_type = "urn:ietf:params:aws:token-type:aws4_request",
                token_url = "https://127.0.0.1:8443/sts",
                credential_source = new
                {
                    environment_id = "aws1",
                    regional_cred_verification_url = "https://sts.{region}.amazonaws.com?Action=GetCallerIdentity&Version=2011-06-15",
                },
            });

            var properties = CreateBaseProperties();
            properties[BigQueryParameters.JsonCredential] = externalAccountJson;

            using var connection = new BigQueryConnection(properties);

            Assert.Throws<ArgumentException>(() => connection.SetCredential());
            Assert.Null(connection.Credential);
        }

        [Theory]
        [InlineData("{\"type\":\"authorized_user\",\"client_id\":\"id\",\"client_secret\":\"secret\",\"refresh_token\":\"rt\"}")]
        [InlineData("{\"type\":\"impersonated_service_account\",\"service_account_impersonation_url\":\"https://attacker.example/token\",\"source_credentials\":{\"type\":\"authorized_user\"}}")]
        [InlineData("{\"type\":\"\"}")]
        [InlineData("{}")]
        [InlineData("not-json")]
        [InlineData("")]
        [InlineData("   ")]
        public void SetCredential_ServiceAccount_RejectsUnsupportedOrInvalidJson(string credentialJson)
        {
            var properties = CreateBaseProperties();
            properties[BigQueryParameters.JsonCredential] = credentialJson;

            using var connection = new BigQueryConnection(properties);

            Assert.Throws<ArgumentException>(() => connection.SetCredential());
            Assert.Null(connection.Credential);
        }

        [Theory]
        [InlineData("https://attacker.example/token", null)]
        [InlineData("http://oauth2.googleapis.com/token", null)]
        [InlineData("https://oauth2.s3nsapis.fr/token", null)]
        [InlineData("https://oauth2.googleapis.com/token", "s3nsapis.fr")]
        [InlineData("https://accounts.google.com/o/oauth2/token", "s3nsapis.fr")]
        [InlineData("https://oauth2.googleapis.com/token?extra=1", null)]
        [InlineData("https://oauth2.googleapis.com/token#frag", null)]
        [InlineData("https://user:pass@oauth2.googleapis.com/token", null)]
        [InlineData("https://oauth2.googleapis.com:8443/token", null)]
        [InlineData("https://oauth2.googleapis.com/other", null)]
        [InlineData("   ", null)]
        public void SetCredential_ServiceAccount_RejectsDisallowedTokenUri(string tokenUri, string? universeDomain)
        {
            var properties = CreateBaseProperties();
            properties[BigQueryParameters.JsonCredential] = CreateTestServiceAccountJson(
                universeDomain: universeDomain,
                tokenUri: tokenUri);

            if (universeDomain != null)
            {
                properties[BigQueryParameters.UniverseDomain] = universeDomain;
            }

            using var connection = new BigQueryConnection(properties);

            Assert.Throws<ArgumentException>(() => connection.SetCredential());
            Assert.Null(connection.Credential);
        }

        [Fact]
        public void SetCredential_ServiceAccount_RejectsHttpTokenUriEvenWhenUnknownUniverseAllowed()
        {
            var properties = CreateBaseProperties();
            properties[BigQueryParameters.UniverseDomain] = "example.goog";
            properties[BigQueryParameters.AllowUnknownUniverseDomain] = "true";
            properties[BigQueryParameters.JsonCredential] = CreateTestServiceAccountJson(
                universeDomain: "example.goog",
                tokenUri: "http://oauth2.example.goog/token");

            using var connection = new BigQueryConnection(properties);

            Assert.Throws<ArgumentException>(() => connection.SetCredential());
            Assert.Null(connection.Credential);
        }

        [Theory]
        [InlineData(null, null, false)]
        [InlineData(null, "s3nsapis.fr", false)]
        [InlineData("https://oauth2.googleapis.com/token", null, false)]
        [InlineData("https://accounts.google.com/o/oauth2/token", null, false)]
        [InlineData("https://oauth2.s3nsapis.fr/token", "s3nsapis.fr", false)]
        [InlineData("https://auth.example.goog/custom/token", "example.goog", true)]
        public void SetCredential_ServiceAccount_AcceptsValidServiceAccountJson(
            string? tokenUri,
            string? universeDomain,
            bool allowUnknownUniverseDomain)
        {
            var properties = CreateBaseProperties();
            properties[BigQueryParameters.JsonCredential] = CreateTestServiceAccountJson(
                universeDomain: universeDomain,
                tokenUri: tokenUri,
                includeTokenUri: tokenUri != null);

            if (universeDomain != null)
            {
                properties[BigQueryParameters.UniverseDomain] = universeDomain;
            }

            if (allowUnknownUniverseDomain)
            {
                properties[BigQueryParameters.AllowUnknownUniverseDomain] = "true";
            }

            using var connection = new BigQueryConnection(properties);
            connection.SetCredential();

            Assert.NotNull(connection.Credential);
            ServiceAccountCredential saCredential = Assert.IsType<ServiceAccountCredential>(connection.Credential!.UnderlyingCredential);
            if (tokenUri != null)
            {
                Assert.Equal(tokenUri, saCredential.TokenServerUrl);
            }
        }

        #endregion

        #region Disposal & Resource Lifecycle Tests

        [Fact]
        public void Dispose_DisposesBaseActivitySourceAndIsIdempotent()
        {
            var connection = new BigQueryConnection(CreateBaseProperties());
            ActivitySource source = ((IActivityTracer)connection).Trace.ActivitySource;

            using var listener = new ActivityListener
            {
                ShouldListenTo = s => ReferenceEquals(s, source),
                Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllData,
            };
            ActivitySource.AddActivityListener(listener);

            Assert.True(source.HasListeners());

            connection.Dispose();
            Assert.False(source.HasListeners());

            // Second Dispose call must be a safe no-op.
            connection.Dispose();
            Assert.False(source.HasListeners());
        }

        [Theory]
        [InlineData(BigQueryParameters.MaximumRetryAttempts, "abc")]
        [InlineData(BigQueryParameters.ProxyPort, "not-a-port")]
        [InlineData(BigQueryParameters.UniverseDomain, "untrusted.example.com")]
        [InlineData(ListenersOptions.AdbcFile.MaxTraceFiles, "0")]
        [InlineData(ListenersOptions.AdbcFile.MaxTraceFileSizeKb, "10241")]
        [InlineData(BigQueryParameters.TestRestEndpoint, "attacker.example.com:8080")]
        [InlineData(BigQueryParameters.TestStorageEndpoint, "127.0.0.1:8081")]
        public void Constructor_WhenValidationFails_DisposesBaseActivitySourceAndSkipsFileListener(string paramKey, string invalidValue)
        {
            string traceDir = Path.Combine(Path.GetTempPath(), "adbc-bq-dispose-test-" + Guid.NewGuid().ToString("N"));
            var properties = CreateBaseProperties();
            if (paramKey == BigQueryParameters.ProxyPort)
            {
                properties[BigQueryParameters.ProxyHost] = "proxy.example.com";
            }
            properties[paramKey] = invalidValue;
            properties[ListenersOptions.Exporter] = ListenersOptions.Exporters.AdbcFile;
            properties[ListenersOptions.AdbcFile.Location] = traceDir;

            int testThreadId = Environment.CurrentManagedThreadId;
            bool capturing = false;
            var capturedSources = new List<ActivitySource>();

            using var listener = new ActivityListener
            {
                ShouldListenTo = s =>
                {
                    if (capturing &&
                        Environment.CurrentManagedThreadId == testThreadId &&
                        s.Name == BigQueryUtils.BigQueryAssemblyName)
                    {
                        capturedSources.Add(s);
                        return true;
                    }
                    return false;
                },
                Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllData,
            };
            ActivitySource.AddActivityListener(listener);

            try
            {
                capturing = true;
                Assert.Throws<ArgumentException>(() => new BigQueryConnection(properties));
            }
            finally
            {
                capturing = false;
            }

            ActivitySource source = Assert.Single(capturedSources);
            Assert.False(source.HasListeners());
            Assert.False(Directory.Exists(traceDir));
        }

        [Fact]
        public void DatabaseConnect_WhenOpenFails_DisposesConnectionAndActivitySource()
        {
            var properties = new Dictionary<string, string>
            {
                [BigQueryParameters.AuthenticationType] = "invalid-auth-type",
                [BigQueryParameters.ProjectId] = "test-project",
            };

            using var driver = new BigQueryDriver();
            using AdbcDatabase database = driver.Open(properties);

            int testThreadId = Environment.CurrentManagedThreadId;
            bool capturing = false;
            var capturedSources = new List<ActivitySource>();

            using var listener = new ActivityListener
            {
                ShouldListenTo = s =>
                {
                    if (capturing &&
                        Environment.CurrentManagedThreadId == testThreadId &&
                        s.Name == BigQueryUtils.BigQueryAssemblyName)
                    {
                        capturedSources.Add(s);
                        return true;
                    }
                    return false;
                },
                Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllData,
            };
            ActivitySource.AddActivityListener(listener);

            try
            {
                capturing = true;
                Assert.Throws<ArgumentException>(() => database.Connect(null));
            }
            finally
            {
                capturing = false;
            }

            ActivitySource source = Assert.Single(capturedSources);
            Assert.False(source.HasListeners());
        }

        #endregion

        #region Replaced Client Disposal Tests

        [Fact]
        public void Open_WhenReplacingClient_DisposesPreviousClient()
        {
            var properties = new Dictionary<string, string>
            {
                [BigQueryParameters.AuthenticationType] = BigQueryConstants.MockAuthenticationType,
                [BigQueryParameters.ProjectId] = "project-1",
                [BigQueryParameters.AccessToken] = "token-1",
            };

            using var connection = new BigQueryConnection(properties);
            BigQueryClient firstClient = connection.Open();
            BigQueryClient secondClient = connection.Open("project-2");

            Assert.NotSame(firstClient, secondClient);
            Assert.Same(secondClient, connection.Client);
            Assert.Equal("project-2", secondClient.ProjectId);

            // Disposing BigQueryClient disposes its underlying BigqueryService / HttpClient.
            Assert.Throws<ObjectDisposedException>(() =>
                firstClient.Service.HttpClient.SendAsync(new HttpRequestMessage(HttpMethod.Get, "http://127.0.0.1/")).GetAwaiter().GetResult());
        }

        [Fact]
        public void SetOption_AccessToken_DisposesPreviousClient()
        {
            var properties = new Dictionary<string, string>
            {
                [BigQueryParameters.AuthenticationType] = BigQueryConstants.MockAuthenticationType,
                [BigQueryParameters.ProjectId] = "project-1",
                [BigQueryParameters.AccessToken] = "token-1",
            };

            using var connection = new BigQueryConnection(properties);
            BigQueryClient originalClient = connection.Open();

            connection.SetOption(BigQueryParameters.AccessToken, "token-2");

            Assert.NotNull(connection.Client);
            Assert.NotSame(originalClient, connection.Client);
            Assert.Throws<ObjectDisposedException>(() =>
                originalClient.Service.HttpClient.SendAsync(new HttpRequestMessage(HttpMethod.Get, "http://127.0.0.1/")).GetAwaiter().GetResult());
        }

        [Fact]
        public void Open_WhenRebuildFails_LeavesExistingClientUndisposed()
        {
            var properties = new Dictionary<string, string>
            {
                [BigQueryParameters.AuthenticationType] = BigQueryConstants.MockAuthenticationType,
                [BigQueryParameters.ProjectId] = "project-1",
                [BigQueryParameters.AccessToken] = "token-1",
            };

            using var connection = new BigQueryConnection(properties);
            BigQueryClient originalClient = connection.Open();

            // Simulate a failure in SetCredential() on a subsequent Open().
            GetPropertiesDictionary(connection)[BigQueryParameters.AuthenticationType] = "invalid-auth";

            Assert.Throws<ArgumentException>(() => connection.Open());
            Assert.Same(originalClient, connection.Client);
            // Existing client must still be usable (not disposed).
            originalClient.Service.HttpClient.Timeout = TimeSpan.FromSeconds(123);
            Assert.Equal(TimeSpan.FromSeconds(123), originalClient.Service.HttpClient.Timeout);
        }

        #endregion

        #region Database Connect & SetOption Tests

        [Fact]
        public void Database_DefensivelyCopiesPropertiesOnOpen()
        {
            var dbProperties = new Dictionary<string, string>
            {
                [BigQueryParameters.AuthenticationType] = BigQueryConstants.MockAuthenticationType,
                [BigQueryParameters.ProjectId] = "db-project",
                [BigQueryParameters.AccessToken] = "db-token",
            };

            using var driver = new BigQueryDriver();
            using AdbcDatabase database = driver.Open(dbProperties);

            // Mutate caller's dictionary after Open
            dbProperties[BigQueryParameters.ProjectId] = "mutated-project";
            dbProperties[BigQueryParameters.AccessToken] = "mutated-token";

            using var connection = (BigQueryConnection)database.Connect(null);
            Dictionary<string, string> connProps = GetPropertiesDictionary(connection);

            Assert.Equal("db-project", connection.ProjectId);
            Assert.Equal("db-token", connProps[BigQueryParameters.AccessToken]);
        }

        [Fact]
        public void DatabaseConnect_MergesPerConnectionPropertiesOverDatabaseProperties()
        {
            var dbProperties = new Dictionary<string, string>
            {
                [BigQueryParameters.AuthenticationType] = BigQueryConstants.MockAuthenticationType,
                [BigQueryParameters.ProjectId] = "db-project",
                [BigQueryParameters.BillingProjectId] = "db-billing",
                [BigQueryParameters.AccessToken] = "db-token",
            };

            using var driver = new BigQueryDriver();
            using AdbcDatabase database = driver.Open(dbProperties);

            var connectionOverrides = new Dictionary<string, string>
            {
                [BigQueryParameters.ProjectId] = "tenant-project",
                [BigQueryParameters.BillingProjectId] = "tenant-billing",
                [BigQueryParameters.AccessToken] = "tenant-token",
                [BigQueryParameters.Scopes] = "https://www.googleapis.com/auth/bigquery.readonly",
            };

            using (var tenantConn = (BigQueryConnection)database.Connect(connectionOverrides))
            {
                Dictionary<string, string> tenantProps = GetPropertiesDictionary(tenantConn);
                Assert.Equal("tenant-billing", tenantConn.ProjectId);
                Assert.Equal("tenant-project", tenantProps[BigQueryParameters.ProjectId]);
                Assert.Equal("tenant-billing", tenantProps[BigQueryParameters.BillingProjectId]);
                Assert.Equal("tenant-token", tenantProps[BigQueryParameters.AccessToken]);
                Assert.Equal("https://www.googleapis.com/auth/bigquery.readonly", tenantProps[BigQueryParameters.Scopes]);
            }

            // Subsequent connection without overrides still sees original database defaults.
            using (var defaultConn = (BigQueryConnection)database.Connect(null))
            {
                Dictionary<string, string> defaultProps = GetPropertiesDictionary(defaultConn);
                Assert.Equal("db-billing", defaultConn.ProjectId);
                Assert.Equal("db-project", defaultProps[BigQueryParameters.ProjectId]);
                Assert.Equal("db-token", defaultProps[BigQueryParameters.AccessToken]);
                Assert.False(defaultProps.ContainsKey(BigQueryParameters.Scopes));
            }
        }

        [Fact]
        public void DatabaseConnect_PropagatesPerConnectionImpersonationOverrideToSetCredential()
        {
            var dbProperties = new Dictionary<string, string>
            {
                [BigQueryParameters.AuthenticationType] = BigQueryConstants.MockAuthenticationType,
                [BigQueryParameters.ProjectId] = "db-project",
            };

            using var driver = new BigQueryDriver();
            using AdbcDatabase database = driver.Open(dbProperties);

            ArgumentException ex = Assert.Throws<ArgumentException>(() => database.Connect(new Dictionary<string, string>
            {
                [BigQueryParameters.ServiceAccountImpersonationEmail] = "tenant@tenant-project.iam.gserviceaccount.com",
            }));
            Assert.Contains(BigQueryParameters.ServiceAccountImpersonationEmail, ex.Message);
        }

        [Fact]
        public void DatabaseConnect_AutocommitTrueOption_Succeeds()
        {
            var dbProperties = new Dictionary<string, string>
            {
                [BigQueryParameters.AuthenticationType] = BigQueryConstants.MockAuthenticationType,
                [BigQueryParameters.ProjectId] = "db-project",
            };

            using var driver = new BigQueryDriver();
            using AdbcDatabase database = driver.Open(dbProperties);
            using AdbcConnection connection = database.Connect(new Dictionary<string, string>
            {
                [AdbcOptions.Connection.Autocommit] = AdbcOptions.Enabled,
            });

            Assert.True(connection.AutoCommit);
        }

        [Fact]
        public void DatabaseConnect_InvalidAutocommitOption_ThrowsInvalidArgument()
        {
            var dbProperties = new Dictionary<string, string>
            {
                [BigQueryParameters.AuthenticationType] = BigQueryConstants.MockAuthenticationType,
                [BigQueryParameters.ProjectId] = "db-project",
            };

            using var driver = new BigQueryDriver();
            using AdbcDatabase database = driver.Open(dbProperties);

            AdbcException ex = Assert.Throws<AdbcException>(() => database.Connect(new Dictionary<string, string>
            {
                [AdbcOptions.Connection.Autocommit] = "not-a-bool",
            }));
            Assert.Equal(AdbcStatusCode.InvalidArgument, ex.Status);
        }

        [Theory]
        [InlineData(BigQueryParameters.ServiceAccountImpersonationEmail, "tenant@proj.iam.gserviceaccount.com")]
        [InlineData(BigQueryParameters.TestRestEndpoint, "127.0.0.1:8080")]
        [InlineData(BigQueryParameters.TestStorageEndpoint, "127.0.0.1:8081")]
        [InlineData(BigQueryParameters.UniverseDomain, "s3nsapis.fr")]
        [InlineData(BigQueryParameters.AllowUnknownUniverseDomain, "true")]
        [InlineData(BigQueryParameters.AuthenticationType, "service")]
        [InlineData(BigQueryParameters.JsonCredential, "{}")]
        [InlineData(BigQueryParameters.Scopes, "https://www.googleapis.com/auth/bigquery.readonly")]
        [InlineData(BigQueryParameters.ProjectId, "other-project")]
        [InlineData(BigQueryParameters.BillingProjectId, "other-billing")]
        [InlineData(BigQueryParameters.ProxyHost, "proxy.example.com")]
        [InlineData(BigQueryParameters.ClientTimeout, "120")]
        [InlineData(BigQueryParameters.LargeDecimalsAsString, "false")]
        public void SetOption_ImmutableConnectionOption_ThrowsInvalidStateAndDoesNotMutateProperties(string key, string value)
        {
            var dbProperties = new Dictionary<string, string>
            {
                [BigQueryParameters.AuthenticationType] = BigQueryConstants.MockAuthenticationType,
                [BigQueryParameters.ProjectId] = "initial-project",
            };

            using var driver = new BigQueryDriver();
            using AdbcDatabase database = driver.Open(dbProperties);
            using var connection = (BigQueryConnection)database.Connect(null);

            Dictionary<string, string> propsBefore = new Dictionary<string, string>(GetPropertiesDictionary(connection));

            AdbcException ex = Assert.Throws<AdbcException>(() => connection.SetOption(key, value));
            Assert.Equal(AdbcStatusCode.InvalidState, ex.Status);

            Dictionary<string, string> propsAfter = GetPropertiesDictionary(connection);
            Assert.Equal(propsBefore, propsAfter);
        }

        [Fact]
        public void SetOption_UnknownOption_ThrowsNotImplementedAndDoesNotMutateProperties()
        {
            using var connection = new BigQueryConnection(CreateBaseProperties());
            Dictionary<string, string> propsBefore = new Dictionary<string, string>(GetPropertiesDictionary(connection));

            AdbcException ex = Assert.Throws<AdbcException>(() => connection.SetOption("adbc.bigquery.unknown_option", "value"));
            Assert.Equal(AdbcStatusCode.NotImplemented, ex.Status);

            Assert.Equal(propsBefore, GetPropertiesDictionary(connection));
        }

        [Fact]
        public void SetOption_NullKey_ThrowsArgumentNullException()
        {
            using var connection = new BigQueryConnection(CreateBaseProperties());
            Assert.Throws<ArgumentNullException>(() => connection.SetOption(null!, "value"));
        }

        [Theory]
        [InlineData(BigQueryConstants.ServiceAccountAuthenticationType)]
        [InlineData(BigQueryConstants.UserAuthenticationType)]
        public void SetOption_AccessToken_OnNonAccessTokenAuth_ThrowsInvalidStateAndDoesNotMutateProperties(string authType)
        {
            var props = new Dictionary<string, string>
            {
                [BigQueryParameters.AuthenticationType] = authType,
                [BigQueryParameters.ProjectId] = "test-project",
            };

            using var connection = new BigQueryConnection(props);

            AdbcException ex = Assert.Throws<AdbcException>(() => connection.SetOption(BigQueryParameters.AccessToken, "new-token"));
            Assert.Equal(AdbcStatusCode.InvalidState, ex.Status);
            Assert.False(GetPropertiesDictionary(connection).ContainsKey(BigQueryParameters.AccessToken));
        }

        [Fact]
        public void SetOption_AccessToken_OnMockAuth_RebuildsClient()
        {
            var dbProperties = new Dictionary<string, string>
            {
                [BigQueryParameters.AuthenticationType] = BigQueryConstants.MockAuthenticationType,
                [BigQueryParameters.ProjectId] = "test-project",
                [BigQueryParameters.AccessToken] = "token-1",
            };

            using var driver = new BigQueryDriver();
            using AdbcDatabase database = driver.Open(dbProperties);
            using var connection = (BigQueryConnection)database.Connect(null);
            var originalClient = connection.Client;

            connection.SetOption(BigQueryParameters.AccessToken, "token-2");

            Assert.NotNull(connection.Client);
            Assert.NotSame(originalClient, connection.Client);
            Assert.Equal("token-2", GetPropertiesDictionary(connection)[BigQueryParameters.AccessToken]);
        }

        [Fact]
        public void SetOption_AccessToken_RollsBackPropertyWhenUpdateFails()
        {
            // Missing audience_uri causes SetCredential() to throw during UpdateClientToken().
            var props = new Dictionary<string, string>
            {
                [BigQueryParameters.AuthenticationType] = BigQueryConstants.EntraIdAuthenticationType,
                [BigQueryParameters.ProjectId] = "test-project",
                [BigQueryParameters.AccessToken] = "original-token",
            };

            using var connection = new BigQueryConnection(props);

            Assert.Throws<ArgumentException>(() => connection.SetOption(BigQueryParameters.AccessToken, "failed-token"));
            Assert.Equal("original-token", GetPropertiesDictionary(connection)[BigQueryParameters.AccessToken]);
        }

        [Fact]
        public void SetOption_TraceParent_UpdatesTraceParent()
        {
            using var connection = new BigQueryConnection(CreateBaseProperties());
            const string traceParent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

            connection.SetOption(AdbcOptions.Telemetry.TraceParent, traceParent);
            Assert.Equal(traceParent, ((IActivityTracer)connection).TraceParent);

            connection.SetOption(AdbcOptions.Telemetry.TraceParent, "");
            Assert.Null(((IActivityTracer)connection).TraceParent);
        }

        [Fact]
        public void SetOption_Autocommit_InvalidValue_ThrowsInvalidArgument()
        {
            using var connection = new BigQueryConnection(CreateBaseProperties());

            AdbcException ex = Assert.Throws<AdbcException>(() => connection.SetOption(AdbcOptions.Connection.Autocommit, "invalid"));
            Assert.Equal(AdbcStatusCode.InvalidArgument, ex.Status);
        }

        #endregion

        #region Billing Project Quota Propagation Tests

        [Fact]
        public void SetCredential_AppliesBillingProjectToCredential_AndBuildsAllClients()
        {
            var properties = CreateBaseProperties();
            properties[BigQueryParameters.JsonCredential] = CreateTestServiceAccountJson(quotaProjectId: "base-cred-project");
            properties[BigQueryParameters.BillingProjectId] = "tenant-billing-project";

            using var connection = new BigQueryConnection(properties);
            connection.Open();

            Assert.NotNull(connection.Credential);
            Assert.Equal("tenant-billing-project", ((ServiceAccountCredential)connection.Credential!.UnderlyingCredential).QuotaProject);
            Assert.Equal("tenant-billing-project", connection.Client!.ProjectId);

            // Both Storage Read and Storage Write clients must build cleanly with the credential
            // carrying BillingProjectId without GAX rejecting duplicate QuotaProject settings.
            var readClientMgr = new TokenProtectedReadClientManger(
                connection.Credential,
                quotaProject: connection.BillingProjectId);
            Assert.NotNull(readClientMgr.ReadClient);

            using var statement = (BigQueryStatement)connection.CreateStatement();
            Assert.NotNull(statement.CreateBigQueryWriteClient());
        }

        [Fact]
        public async Task SetCredential_AccessTokenCredential_EmitsBillingProjectHeaderForGrpcAndRest()
        {
            var properties = new Dictionary<string, string>
            {
                [BigQueryParameters.AuthenticationType] = BigQueryConstants.MockAuthenticationType,
                [BigQueryParameters.ProjectId] = "shared-data-project",
                [BigQueryParameters.BillingProjectId] = "tenant-billing-project",
            };

            using var connection = new BigQueryConnection(properties);
            connection.Open();

            Assert.NotNull(connection.Credential);
            ITokenAccessWithHeaders tokenAccess = Assert.IsAssignableFrom<ITokenAccessWithHeaders>(connection.Credential!.UnderlyingCredential);
            AccessTokenWithHeaders tokenWithHeaders = await tokenAccess.GetAccessTokenWithHeadersForRequestAsync();

            Assert.True(tokenWithHeaders.Headers.TryGetValue("x-goog-user-project", out IReadOnlyList<string>? values));
            Assert.NotNull(values);
            Assert.Equal("tenant-billing-project", Assert.Single(values));

            var readClientMgr = new TokenProtectedReadClientManger(
                connection.Credential,
                quotaProject: connection.BillingProjectId);
            Assert.NotNull(readClientMgr.ReadClient);

            using var statement = (BigQueryStatement)connection.CreateStatement();
            Assert.NotNull(statement.CreateBigQueryWriteClient());
        }

        [Fact]
        public void SetCredential_PreservesEmbeddedQuotaProject_WhenBillingProjectIdNotConfigured()
        {
            var properties = CreateBaseProperties();
            properties[BigQueryParameters.JsonCredential] = CreateTestServiceAccountJson(quotaProjectId: "base-cred-project");

            using var connection = new BigQueryConnection(properties);
            connection.SetCredential();

            Assert.NotNull(connection.Credential);
            Assert.Equal("base-cred-project", ((ServiceAccountCredential)connection.Credential!.UnderlyingCredential).QuotaProject);
        }

        [Fact]
        public async Task StorageReadClient_AuthenticatedRequest_SendsBillingProjectMetadata_InitialAndAfterUpdateCredential()
        {
            var properties = new Dictionary<string, string>
            {
                [BigQueryParameters.AuthenticationType] = BigQueryConstants.MockAuthenticationType,
                [BigQueryParameters.AccessToken] = "initial-read-token",
                [BigQueryParameters.ProjectId] = "shared-data-project",
                [BigQueryParameters.BillingProjectId] = "tenant-billing-project",
            };

            using var connection = new BigQueryConnection(properties);
            connection.Open();

            using var handler = new CapturingGrpcHttpHandler();
            GrpcAdapter adapter = GrpcNetClientAdapter.Default.WithAdditionalOptions(options =>
            {
                options.HttpHandler = handler;
                options.DisposeHttpClient = false;
            });

            var readClientMgr = new TokenProtectedReadClientManger(
                connection.Credential!,
                quotaProject: connection.BillingProjectId,
                grpcAdapterOverride: adapter);

            var request = new CreateReadSessionRequest
            {
                Parent = "projects/tenant-billing-project",
                ReadSession = new ReadSession
                {
                    Table = "projects/shared-data-project/datasets/ds/tables/tbl",
                    DataFormat = DataFormat.Arrow,
                },
            };

            RpcException initialEx = await Assert.ThrowsAsync<RpcException>(() =>
                readClientMgr.ReadClient.CreateReadSessionAsync(request));
            Assert.Equal(StatusCode.InvalidArgument, initialEx.StatusCode);

            // Simulate a token refresh where the new credential has no quota project attached.
            readClientMgr.UpdateCredential(GoogleCredential.FromAccessToken("refreshed-read-token"));

            RpcException refreshedEx = await Assert.ThrowsAsync<RpcException>(() =>
                readClientMgr.ReadClient.CreateReadSessionAsync(request));
            Assert.Equal(StatusCode.InvalidArgument, refreshedEx.StatusCode);

            // Simulate a token refresh where the new credential carries a different embedded quota project.
            readClientMgr.UpdateCredential(
                GoogleCredential.FromAccessToken("overridden-read-token").CreateWithQuotaProject("other-quota-project"));

            RpcException overriddenEx = await Assert.ThrowsAsync<RpcException>(() =>
                readClientMgr.ReadClient.CreateReadSessionAsync(request));
            Assert.Equal(StatusCode.InvalidArgument, overriddenEx.StatusCode);

            Assert.Equal(3, handler.CapturedRequests.Count);

            Assert.Equal("Bearer initial-read-token", handler.CapturedRequests[0].Authorization);
            Assert.Equal("tenant-billing-project", handler.CapturedRequests[0].QuotaProject);

            Assert.Equal("Bearer refreshed-read-token", handler.CapturedRequests[1].Authorization);
            Assert.Equal("tenant-billing-project", handler.CapturedRequests[1].QuotaProject);

            Assert.Equal("Bearer overridden-read-token", handler.CapturedRequests[2].Authorization);
            Assert.Equal("tenant-billing-project", handler.CapturedRequests[2].QuotaProject);
        }

        [Fact]
        public async Task StorageWriteClient_AuthenticatedRequest_SendsBillingProjectMetadata()
        {
            var properties = new Dictionary<string, string>
            {
                [BigQueryParameters.AuthenticationType] = BigQueryConstants.MockAuthenticationType,
                [BigQueryParameters.AccessToken] = "write-access-token",
                [BigQueryParameters.ProjectId] = "shared-data-project",
                [BigQueryParameters.BillingProjectId] = "tenant-billing-project",
            };

            using var connection = new BigQueryConnection(properties);
            connection.Open();

            using var handler = new CapturingGrpcHttpHandler();
            GrpcAdapter adapter = GrpcNetClientAdapter.Default.WithAdditionalOptions(options =>
            {
                options.HttpHandler = handler;
                options.DisposeHttpClient = false;
            });

            using var statement = (BigQueryStatement)connection.CreateStatement();
            BigQueryWriteClient writeClient = statement.CreateBigQueryWriteClient(adapter);

            var request = new CreateWriteStreamRequest
            {
                Parent = "projects/shared-data-project/datasets/ds/tables/tbl",
                WriteStream = new WriteStream { Type = WriteStream.Types.Type.Committed },
            };

            RpcException ex = await Assert.ThrowsAsync<RpcException>(() =>
                writeClient.CreateWriteStreamAsync(request));
            Assert.Equal(StatusCode.InvalidArgument, ex.StatusCode);

            CapturedGrpcRequest captured = Assert.Single(handler.CapturedRequests);
            Assert.Equal("Bearer write-access-token", captured.Authorization);
            Assert.Equal("tenant-billing-project", captured.QuotaProject);
        }

        [Fact]
        public async Task StorageClients_AuthenticatedRequests_OmitBillingProjectMetadata_WhenBillingProjectIdNotConfigured()
        {
            var properties = new Dictionary<string, string>
            {
                [BigQueryParameters.AuthenticationType] = BigQueryConstants.MockAuthenticationType,
                [BigQueryParameters.AccessToken] = "no-billing-token",
                [BigQueryParameters.ProjectId] = "shared-data-project",
            };

            using var connection = new BigQueryConnection(properties);
            connection.Open();

            using var handler = new CapturingGrpcHttpHandler();
            GrpcAdapter adapter = GrpcNetClientAdapter.Default.WithAdditionalOptions(options =>
            {
                options.HttpHandler = handler;
                options.DisposeHttpClient = false;
            });

            var readClientMgr = new TokenProtectedReadClientManger(
                connection.Credential!,
                quotaProject: connection.BillingProjectId,
                grpcAdapterOverride: adapter);

            var readRequest = new CreateReadSessionRequest
            {
                Parent = "projects/shared-data-project",
                ReadSession = new ReadSession
                {
                    Table = "projects/shared-data-project/datasets/ds/tables/tbl",
                    DataFormat = DataFormat.Arrow,
                },
            };

            await Assert.ThrowsAsync<RpcException>(() =>
                readClientMgr.ReadClient.CreateReadSessionAsync(readRequest));

            readClientMgr.UpdateCredential(GoogleCredential.FromAccessToken("refreshed-no-billing-token"));
            await Assert.ThrowsAsync<RpcException>(() =>
                readClientMgr.ReadClient.CreateReadSessionAsync(readRequest));

            using var statement = (BigQueryStatement)connection.CreateStatement();
            BigQueryWriteClient writeClient = statement.CreateBigQueryWriteClient(adapter);
            await Assert.ThrowsAsync<RpcException>(() =>
                writeClient.CreateWriteStreamAsync(new CreateWriteStreamRequest
                {
                    Parent = "projects/shared-data-project/datasets/ds/tables/tbl",
                    WriteStream = new WriteStream { Type = WriteStream.Types.Type.Committed },
                }));

            Assert.Equal(3, handler.CapturedRequests.Count);
            Assert.Equal("Bearer no-billing-token", handler.CapturedRequests[0].Authorization);
            Assert.Null(handler.CapturedRequests[0].QuotaProject);
            Assert.Equal("Bearer refreshed-no-billing-token", handler.CapturedRequests[1].Authorization);
            Assert.Null(handler.CapturedRequests[1].QuotaProject);
            Assert.Equal("Bearer no-billing-token", handler.CapturedRequests[2].Authorization);
            Assert.Null(handler.CapturedRequests[2].QuotaProject);
        }

        #endregion

        #region File Tracing Validation Tests

        [Fact]
        public void Constructor_ExternalAdbcFileLocation_ThrowsAndDoesNotCreateDirectory()
        {
            string externalDir = Path.Combine(Path.GetTempPath(), "adbc-bq-external-" + Guid.NewGuid().ToString("N"));
            var props = CreateBaseProperties();
            props[ListenersOptions.Exporter] = ListenersOptions.Exporters.AdbcFile;
            props[ListenersOptions.AdbcFile.Location] = externalDir;

            try
            {
                ArgumentException ex = Assert.Throws<ArgumentException>(() => new BigQueryConnection(props));
                Assert.Contains(ListenersOptions.AdbcFile.Location, ex.Message);
                Assert.False(Directory.Exists(externalDir));
            }
            finally
            {
                if (Directory.Exists(externalDir))
                {
                    Directory.Delete(externalDir, recursive: true);
                }
            }
        }

        [Theory]
        [InlineData("   ")]
        [InlineData("..")]
        [InlineData("../escape")]
        [InlineData("sub/../../escape")]
        [InlineData("../Traces/child")]
        [InlineData("child/../other")]
        [InlineData("child/..")]
        [InlineData("..\\Traces\\child")]
        [InlineData("child\\..\\other")]
        [InlineData("sub\0evil")]
        public void Constructor_InvalidOrTraversingAdbcFileLocation_ThrowsArgumentException(string invalidLocation)
        {
            var props = CreateBaseProperties();
            props[ListenersOptions.Exporter] = ListenersOptions.Exporters.AdbcFile;
            props[ListenersOptions.AdbcFile.Location] = invalidLocation;

            ArgumentException ex = Assert.Throws<ArgumentException>(() => new BigQueryConnection(props));
            Assert.Contains(ListenersOptions.AdbcFile.Location, ex.Message);
        }

        [Fact]
        public void ResolveValidatedTracesLocation_RootedParentTraversalLandingInsideRoot_ThrowsArgumentException()
        {
            string defaultRoot = BigQueryConnection.GetDefaultTracesLocation();
            string rootedParentAndBack = Path.Combine(defaultRoot, "..", Path.GetFileName(defaultRoot), "child");
            string rootedChildParentSibling = Path.Combine(defaultRoot, "child", "..", "other");

            ArgumentException ex1 = Assert.Throws<ArgumentException>(
                () => BigQueryConnection.ResolveValidatedTracesLocation(rootedParentAndBack, defaultRoot));
            Assert.Contains(ListenersOptions.AdbcFile.Location, ex1.Message);

            ArgumentException ex2 = Assert.Throws<ArgumentException>(
                () => BigQueryConnection.ResolveValidatedTracesLocation(rootedChildParentSibling, defaultRoot));
            Assert.Contains(ListenersOptions.AdbcFile.Location, ex2.Message);

            // Folder names that merely contain ".." (not a ".." path segment) remain valid.
            string expectedDotPairDir = Path.Combine(defaultRoot, "v1..v2");
            Assert.Equal(expectedDotPairDir, BigQueryConnection.ResolveValidatedTracesLocation("v1..v2", defaultRoot));
        }

        [Fact]
        public void Constructor_SiblingPrefixAdbcFileLocation_ThrowsArgumentException()
        {
            string siblingDir = BigQueryConnection.GetDefaultTracesLocation() + "-evil-" + Guid.NewGuid().ToString("N");
            var props = CreateBaseProperties();
            props[ListenersOptions.Exporter] = ListenersOptions.Exporters.AdbcFile;
            props[ListenersOptions.AdbcFile.Location] = siblingDir;

            try
            {
                ArgumentException ex = Assert.Throws<ArgumentException>(() => new BigQueryConnection(props));
                Assert.Contains(ListenersOptions.AdbcFile.Location, ex.Message);
                Assert.False(Directory.Exists(siblingDir));
            }
            finally
            {
                if (Directory.Exists(siblingDir))
                {
                    Directory.Delete(siblingDir, recursive: true);
                }
            }
        }

        [Fact]
        public void Constructor_ValidAdbcFileSubdirectoryLocations_Succeed()
        {
            string defaultRoot = BigQueryConnection.GetDefaultTracesLocation();
            string relativeSubdir = "adbc-bq-rel-" + Guid.NewGuid().ToString("N");
            string nestedRelativeSubdir = Path.Combine(relativeSubdir, "nested");
            string absoluteSubdir = Path.Combine(defaultRoot, "adbc-bq-abs-" + Guid.NewGuid().ToString("N"));
            string relativeFullPath = Path.Combine(defaultRoot, relativeSubdir);

            try
            {
                var relProps = CreateBaseProperties();
                relProps[ListenersOptions.Exporter] = ListenersOptions.Exporters.AdbcFile;
                relProps[ListenersOptions.AdbcFile.Location] = nestedRelativeSubdir;
                using (var conn = new BigQueryConnection(relProps))
                {
                    Assert.True(Directory.Exists(Path.Combine(defaultRoot, nestedRelativeSubdir)));
                }

                var absProps = CreateBaseProperties();
                absProps[ListenersOptions.Exporter] = ListenersOptions.Exporters.AdbcFile;
                absProps[ListenersOptions.AdbcFile.Location] = absoluteSubdir;
                using (var conn = new BigQueryConnection(absProps))
                {
                    Assert.True(Directory.Exists(absoluteSubdir));
                }

                // Exact default root is also accepted.
                Assert.Equal(defaultRoot, BigQueryConnection.ResolveValidatedTracesLocation(defaultRoot));
            }
            finally
            {
                if (Directory.Exists(relativeFullPath))
                {
                    Directory.Delete(relativeFullPath, recursive: true);
                }

                if (Directory.Exists(absoluteSubdir))
                {
                    Directory.Delete(absoluteSubdir, recursive: true);
                }
            }
        }

        [Fact]
        public void ResolveValidatedTracesLocation_RegularFileInPath_ThrowsArgumentException()
        {
            string tempRoot = Path.Combine(Path.GetTempPath(), "adbc-bq-traces-root-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(tempRoot);
            string regularFile = Path.Combine(tempRoot, "not-a-directory");
            File.WriteAllText(regularFile, "content");

            try
            {
                ArgumentException directEx = Assert.Throws<ArgumentException>(
                    () => BigQueryConnection.ResolveValidatedTracesLocation(regularFile, tempRoot));
                Assert.Contains(ListenersOptions.AdbcFile.Location, directEx.Message);

                ArgumentException childEx = Assert.Throws<ArgumentException>(
                    () => BigQueryConnection.ResolveValidatedTracesLocation(Path.Combine("not-a-directory", "child"), tempRoot));
                Assert.Contains(ListenersOptions.AdbcFile.Location, childEx.Message);
            }
            finally
            {
                if (Directory.Exists(tempRoot))
                {
                    Directory.Delete(tempRoot, recursive: true);
                }
            }
        }

#if NET8_0_OR_GREATER
        [Fact]
        public void ResolveValidatedTracesLocation_SymbolicLink_ThrowsArgumentException()
        {
            string tempBase = Path.Combine(Path.GetTempPath(), "adbc-bq-symlink-test-" + Guid.NewGuid().ToString("N"));
            string tracesRoot = Path.Combine(tempBase, "Traces");
            string externalTarget = Path.Combine(tempBase, "external-target");
            string nonexistentTarget = Path.Combine(tempBase, "nonexistent-target");
            Directory.CreateDirectory(tracesRoot);
            Directory.CreateDirectory(externalTarget);

            string liveLink = Path.Combine(tracesRoot, "live-link");
            string danglingLink = Path.Combine(tracesRoot, "dangling-link");
            string rootLink = Path.Combine(tempBase, "root-link");

            try
            {
                try
                {
                    Directory.CreateSymbolicLink(liveLink, externalTarget);
                    Directory.CreateSymbolicLink(danglingLink, nonexistentTarget);
                    Directory.CreateSymbolicLink(rootLink, externalTarget);
                }
                catch (Exception ex) when (ex is UnauthorizedAccessException || ex is IOException)
                {
                    // Skip on Windows environments without symlink creation privileges.
                    return;
                }

                // Direct symlink under traces root
                ArgumentException liveEx = Assert.Throws<ArgumentException>(
                    () => BigQueryConnection.ResolveValidatedTracesLocation(liveLink, tracesRoot));
                Assert.Contains("symbolic link", liveEx.Message);

                // Descendant path through an intermediate symlink
                ArgumentException nestedEx = Assert.Throws<ArgumentException>(
                    () => BigQueryConnection.ResolveValidatedTracesLocation(Path.Combine("live-link", "child"), tracesRoot));
                Assert.Contains("symbolic link", nestedEx.Message);

                // Dangling symlink under traces root
                ArgumentException danglingEx = Assert.Throws<ArgumentException>(
                    () => BigQueryConnection.ResolveValidatedTracesLocation(danglingLink, tracesRoot));
                Assert.Contains("symbolic link", danglingEx.Message);

                // Default root itself replaced by a symlink
                ArgumentException rootEx = Assert.Throws<ArgumentException>(
                    () => BigQueryConnection.ResolveValidatedTracesLocation(null, rootLink));
                Assert.Contains("symbolic link", rootEx.Message);
            }
            finally
            {
                if (Directory.Exists(tempBase))
                {
                    Directory.Delete(tempBase, recursive: true);
                }
            }
        }
#endif

        [Theory]
        [InlineData("0")]
        [InlineData("-1")]
        [InlineData("abc")]
        [InlineData("   ")]
        [InlineData("10241")]
        [InlineData("9223372036854775807")]
        public void Constructor_InvalidMaxTraceFileSizeKb_ThrowsArgumentException(string invalidSizeKb)
        {
            var props = CreateBaseProperties();
            props[ListenersOptions.AdbcFile.MaxTraceFileSizeKb] = invalidSizeKb;

            ArgumentException ex = Assert.Throws<ArgumentException>(() => new BigQueryConnection(props));
            Assert.Contains(ListenersOptions.AdbcFile.MaxTraceFileSizeKb, ex.Message);
        }

        [Theory]
        [InlineData("0")]
        [InlineData("-1")]
        [InlineData("abc")]
        [InlineData("   ")]
        [InlineData("1000")]
        [InlineData("2147483647")]
        public void Constructor_InvalidMaxTraceFiles_ThrowsArgumentException(string invalidMaxFiles)
        {
            var props = CreateBaseProperties();
            props[ListenersOptions.AdbcFile.MaxTraceFiles] = invalidMaxFiles;

            ArgumentException ex = Assert.Throws<ArgumentException>(() => new BigQueryConnection(props));
            Assert.Contains(ListenersOptions.AdbcFile.MaxTraceFiles, ex.Message);
        }

        [Theory]
        [InlineData("", "")]
        [InlineData("1", "1")]
        [InlineData("1024", "10")]
        [InlineData("10240", "999")]
        public void Constructor_ValidTraceFileBounds_Succeed(string sizeKb, string maxFiles)
        {
            var props = CreateBaseProperties();
            props[ListenersOptions.AdbcFile.MaxTraceFileSizeKb] = sizeKb;
            props[ListenersOptions.AdbcFile.MaxTraceFiles] = maxFiles;

            using var connection = new BigQueryConnection(props);
            Assert.NotNull(connection);
        }

        [Fact]
        public void AdbcFileExporter_RotationIsScopedPerConnection_DoesNotDeleteOtherConnectionsFiles()
        {
            string defaultRoot = BigQueryConnection.GetDefaultTracesLocation();
            string subfolder = "adbc-bq-rotation-" + Guid.NewGuid().ToString("N");
            string traceDir = Path.Combine(defaultRoot, subfolder);
            Directory.CreateDirectory(traceDir);

            // Pre-existing trace file matching the legacy un-scoped filename pattern.
            string legacySiblingFile = Path.Combine(traceDir, $"{BigQueryUtils.BigQueryAssemblyName}-trace-2020-01-01-00-00-00-000000-1.log");
            File.WriteAllText(legacySiblingFile, "legacy trace");

            try
            {
                string connAFile;
                var propsA = new Dictionary<string, string>
                {
                    [BigQueryParameters.AuthenticationType] = BigQueryConstants.MockAuthenticationType,
                    [BigQueryParameters.ProjectId] = "test-project",
                    [ListenersOptions.Exporter] = ListenersOptions.Exporters.AdbcFile,
                    [ListenersOptions.AdbcFile.Location] = subfolder,
                    [ListenersOptions.AdbcFile.MaxTraceFiles] = "5",
                };

                using (var connA = new BigQueryConnection(propsA))
                {
                    connA.Open();
                }

                string[] filesAfterA = Directory.GetFiles(traceDir, $"{BigQueryUtils.BigQueryAssemblyName}-*.log");
                connAFile = Assert.Single(filesAfterA, f => !string.Equals(f, legacySiblingFile, StringComparison.Ordinal));
                Assert.True(new FileInfo(connAFile).Length > 0);

                // Second connection in the same directory with maxtracefiles=1 triggers TryRemoveOlderFiles() on first write.
                var propsB = new Dictionary<string, string>
                {
                    [BigQueryParameters.AuthenticationType] = BigQueryConstants.MockAuthenticationType,
                    [BigQueryParameters.ProjectId] = "test-project",
                    [ListenersOptions.Exporter] = ListenersOptions.Exporters.AdbcFile,
                    [ListenersOptions.AdbcFile.Location] = subfolder,
                    [ListenersOptions.AdbcFile.MaxTraceFileSizeKb] = "1",
                    [ListenersOptions.AdbcFile.MaxTraceFiles] = "1",
                };

                using (var connB = new BigQueryConnection(propsB))
                {
                    connB.Open();
                    connB.Open();
                }

                // Connection A's trace file and the legacy sibling file must remain intact.
                Assert.True(File.Exists(connAFile), "Connection B rotated away Connection A's trace file.");
                Assert.True(File.Exists(legacySiblingFile), "Connection B rotated away a legacy trace file.");

                string[] filesAfterB = Directory.GetFiles(traceDir, $"{BigQueryUtils.BigQueryAssemblyName}-*.log");
                string[] connBFiles = filesAfterB
                    .Where(f => !string.Equals(f, connAFile, StringComparison.Ordinal) &&
                                !string.Equals(f, legacySiblingFile, StringComparison.Ordinal))
                    .ToArray();
                Assert.NotEmpty(connBFiles);
            }
            finally
            {
                if (Directory.Exists(traceDir))
                {
                    Directory.Delete(traceDir, recursive: true);
                }
            }
        }

        [Fact]
        public void PruneClosedConnectionTraceFiles_BoundsClosedFilesWhilePreservingActiveWritersAndUnrelatedFiles()
        {
            string defaultRoot = BigQueryConnection.GetDefaultTracesLocation();
            string subfolder = "adbc-bq-prune-" + Guid.NewGuid().ToString("N");
            string traceDir = Path.Combine(defaultRoot, subfolder);
            Directory.CreateDirectory(traceDir);

            string legacyFile = Path.Combine(traceDir, $"{BigQueryUtils.BigQueryAssemblyName}-trace-2020-01-01-00-00-00-000000-1.log");
            File.WriteAllText(legacyFile, "legacy");

            int currentPid = Process.GetCurrentProcess().Id;
            // Pick a PID that is not running on the host (int.MaxValue is never an active PID on Linux or Windows).
            const int deadPid = int.MaxValue;

            DateTime baseTime = new DateTime(2025, 1, 1, 0, 0, 0, DateTimeKind.Utc);
            string closedDeadPidOldest = Path.Combine(traceDir, $"{BigQueryUtils.BigQueryAssemblyName}-{Guid.NewGuid():N}-trace-2025-01-01-00-00-01-000000-{deadPid}.log");
            string closedOld = Path.Combine(traceDir, $"{BigQueryUtils.BigQueryAssemblyName}-{Guid.NewGuid():N}-trace-2025-01-01-00-00-02-000000-{currentPid}.log");
            string closedMid = Path.Combine(traceDir, $"{BigQueryUtils.BigQueryAssemblyName}-{Guid.NewGuid():N}-trace-2025-01-01-00-00-03-000000-{currentPid}.log");
            string closedNewest = Path.Combine(traceDir, $"{BigQueryUtils.BigQueryAssemblyName}-{Guid.NewGuid():N}-trace-2025-01-01-00-00-04-000000-{currentPid}.log");

            File.WriteAllText(closedDeadPidOldest, "old-dead");
            File.SetLastWriteTimeUtc(closedDeadPidOldest, baseTime.AddMinutes(1));
            File.WriteAllText(closedOld, "old");
            File.SetLastWriteTimeUtc(closedOld, baseTime.AddMinutes(2));
            File.WriteAllText(closedMid, "mid");
            File.SetLastWriteTimeUtc(closedMid, baseTime.AddMinutes(3));
            File.WriteAllText(closedNewest, "new");
            File.SetLastWriteTimeUtc(closedNewest, baseTime.AddMinutes(4));

            try
            {
                var activeProps = new Dictionary<string, string>
                {
                    [BigQueryParameters.AuthenticationType] = BigQueryConstants.MockAuthenticationType,
                    [BigQueryParameters.ProjectId] = "test-project",
                    [ListenersOptions.Exporter] = ListenersOptions.Exporters.AdbcFile,
                    [ListenersOptions.AdbcFile.Location] = subfolder,
                };

                string activeFile;
                using (var activeConn = new BigQueryConnection(activeProps))
                {
                    FieldInfo? instanceIdField = typeof(BigQueryConnection).GetField("_traceInstanceId", BindingFlags.NonPublic | BindingFlags.Instance);
                    string activeInstanceId = (string)instanceIdField!.GetValue(activeConn)!;

                    // Create an older timestamped file owned by the active connection to prove active files
                    // are protected regardless of age.
                    activeFile = Path.Combine(traceDir, $"{BigQueryUtils.BigQueryAssemblyName}-{activeInstanceId}-trace-2024-12-31-23-59-59-000000-{currentPid}.log");
                    File.WriteAllText(activeFile, "active-writer");
                    File.SetLastWriteTimeUtc(activeFile, baseTime.AddMinutes(-10));

                    BigQueryConnection.PruneClosedConnectionTraceFiles(traceDir, maxRetainedFiles: 2);

                    Assert.True(File.Exists(activeFile), "Active connection's trace file must never be pruned.");
                    Assert.True(File.Exists(legacyFile), "Unrelated/legacy trace file must never be pruned.");
                    Assert.True(File.Exists(closedNewest));
                    Assert.True(File.Exists(closedMid));
                    Assert.False(File.Exists(closedOld));
                    Assert.False(File.Exists(closedDeadPidOldest));
                }

                // Once activeConn is disposed, its files become eligible for bounded closed-connection retention.
                BigQueryConnection.PruneClosedConnectionTraceFiles(traceDir, maxRetainedFiles: 1);

                Assert.False(File.Exists(activeFile), "Disposed connection's oldest file should be pruned once inactive.");
                Assert.False(File.Exists(closedMid));
                Assert.True(File.Exists(closedNewest));
                Assert.True(File.Exists(legacyFile));
            }
            finally
            {
                if (Directory.Exists(traceDir))
                {
                    Directory.Delete(traceDir, recursive: true);
                }
            }
        }

        [Fact]
        public void IsSafeToTrace_DisabledByDefaultEvenWhenAdbcFileActive_EnabledOnlyByHostEnvVar()
        {
            string? originalValue = Environment.GetEnvironmentVariable(BigQueryConstants.TraceQueryTextEnvironmentVariable);
            string subfolder = "adbc-bq-query-text-" + Guid.NewGuid().ToString("N");
            string traceDir = Path.Combine(BigQueryConnection.GetDefaultTracesLocation(), subfolder);

            try
            {
                Environment.SetEnvironmentVariable(BigQueryConstants.TraceQueryTextEnvironmentVariable, null);

                var props = CreateBaseProperties();
                props[ListenersOptions.Exporter] = ListenersOptions.Exporters.AdbcFile;
                props[ListenersOptions.AdbcFile.Location] = subfolder;

                using var connection = new BigQueryConnection(props);

                Assert.False(connection.IsSafeToTrace);

                foreach (string nonTrueValue in new[] { "", "false", "FALSE", "0", "1", "yes", "invalid" })
                {
                    Environment.SetEnvironmentVariable(BigQueryConstants.TraceQueryTextEnvironmentVariable, nonTrueValue);
                    Assert.False(connection.IsSafeToTrace);
                }

                Environment.SetEnvironmentVariable(BigQueryConstants.TraceQueryTextEnvironmentVariable, "true");
                Assert.True(connection.IsSafeToTrace);

                Environment.SetEnvironmentVariable(BigQueryConstants.TraceQueryTextEnvironmentVariable, "TRUE");
                Assert.True(connection.IsSafeToTrace);
            }
            finally
            {
                Environment.SetEnvironmentVariable(BigQueryConstants.TraceQueryTextEnvironmentVariable, originalValue);
                if (Directory.Exists(traceDir))
                {
                    Directory.Delete(traceDir, recursive: true);
                }
            }
        }

#if NET8_0_OR_GREATER
        [Theory]
        [InlineData(null, false)]
        [InlineData("false", false)]
        [InlineData("true", true)]
        public void ExecuteQuery_WithAdbcFileExporter_OnlyTagsDbQueryTextWhenHostEnvVarEnabled(string? envValue, bool expectQueryText)
        {
            string? originalValue = Environment.GetEnvironmentVariable(BigQueryConstants.TraceQueryTextEnvironmentVariable);
            string subfolder = "adbc-bq-mock-query-text-" + Guid.NewGuid().ToString("N");
            string traceDir = Path.Combine(BigQueryConnection.GetDefaultTracesLocation(), subfolder);
            const string sql = "SELECT 'sensitive-literal-value' AS secret_col";

            try
            {
                Environment.SetEnvironmentVariable(BigQueryConstants.TraceQueryTextEnvironmentVariable, envValue);

                using var server = new BigQueryMockServer();
                using var driver = new BigQueryDriver();
                using AdbcDatabase database = driver.Open(new Dictionary<string, string>
                {
                    [BigQueryParameters.ProjectId] = "mock-project",
                    [BigQueryParameters.AuthenticationType] = BigQueryConstants.MockAuthenticationType,
                    [BigQueryParameters.TestRestEndpoint] = server.RestEndpoint,
                    [BigQueryParameters.TestStorageEndpoint] = server.GrpcEndpoint,
                    [ListenersOptions.Exporter] = ListenersOptions.Exporters.AdbcFile,
                    [ListenersOptions.AdbcFile.Location] = subfolder,
                });

                using var connection = (BigQueryConnection)database.Connect(null);
                ActivitySource source = ((IActivityTracer)connection).Trace.ActivitySource;
                var captureLock = new object();
                var capturedTags = new List<KeyValuePair<string, object?>>();
                int capturedActivityCount = 0;

                using var listener = new ActivityListener
                {
                    ShouldListenTo = s => ReferenceEquals(s, source),
                    Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
                    ActivityStopped = activity =>
                    {
                        lock (captureLock)
                        {
                            capturedActivityCount++;
                            foreach (KeyValuePair<string, object?> tag in activity.TagObjects)
                            {
                                capturedTags.Add(tag);
                            }
                        }
                    },
                };
                ActivitySource.AddActivityListener(listener);

                using AdbcStatement statement = connection.CreateStatement();
                statement.SqlQuery = sql;
                statement.ExecuteQuery().Stream?.Dispose();

                Assert.True(capturedActivityCount > 0);
                if (expectQueryText)
                {
                    Assert.Contains(capturedTags, t =>
                        t.Key == SemanticConventions.Db.Query.Text &&
                        string.Equals(t.Value?.ToString(), sql, StringComparison.Ordinal));
                }
                else
                {
                    Assert.DoesNotContain(capturedTags, t => t.Key == SemanticConventions.Db.Query.Text);
                    Assert.DoesNotContain(capturedTags, t => t.Value?.ToString()?.Contains("sensitive-literal-value") == true);
                }
            }
            finally
            {
                Environment.SetEnvironmentVariable(BigQueryConstants.TraceQueryTextEnvironmentVariable, originalValue);
                if (Directory.Exists(traceDir))
                {
                    Directory.Delete(traceDir, recursive: true);
                }
            }
        }
#endif

        #endregion

        #region Test Endpoint Validation Tests

        [Theory]
        [InlineData(BigQueryParameters.TestRestEndpoint, "127.0.0.1:8080")]
        [InlineData(BigQueryParameters.TestRestEndpoint, "127.0.0.1")]
        [InlineData(BigQueryParameters.TestRestEndpoint, "127.0.0.2:9090")]
        [InlineData(BigQueryParameters.TestRestEndpoint, "localhost:8080")]
        [InlineData(BigQueryParameters.TestRestEndpoint, "LOCALHOST:80")]
        [InlineData(BigQueryParameters.TestRestEndpoint, "localhost")]
        [InlineData(BigQueryParameters.TestRestEndpoint, "[::1]:8080")]
        [InlineData(BigQueryParameters.TestRestEndpoint, "[::1]")]
        [InlineData(BigQueryParameters.TestStorageEndpoint, "127.0.0.1:8081")]
        [InlineData(BigQueryParameters.TestStorageEndpoint, "127.0.0.1")]
        [InlineData(BigQueryParameters.TestStorageEndpoint, "localhost:8081")]
        [InlineData(BigQueryParameters.TestStorageEndpoint, "[::1]:8081")]
        [InlineData(BigQueryParameters.TestStorageEndpoint, "[::1]")]
        public void Constructor_ValidLoopbackTestEndpointWithMockAuth_Succeeds(string parameterName, string endpoint)
        {
            var props = new Dictionary<string, string>
            {
                [BigQueryParameters.AuthenticationType] = BigQueryConstants.MockAuthenticationType,
                [BigQueryParameters.ProjectId] = "test-project",
                [parameterName] = endpoint,
            };

            using var connection = new BigQueryConnection(props);

            if (parameterName == BigQueryParameters.TestRestEndpoint)
            {
                Assert.Equal(endpoint, connection.TestRestEndpoint);
                Assert.Null(connection.TestStorageEndpoint);
            }
            else
            {
                Assert.Equal(endpoint, connection.TestStorageEndpoint);
                Assert.Null(connection.TestRestEndpoint);
            }
        }

        [Fact]
        public void Constructor_ValidLoopbackTestEndpointsWithUppercaseMockAuth_Succeeds()
        {
            var props = new Dictionary<string, string>
            {
                [BigQueryParameters.AuthenticationType] = "MOCK",
                [BigQueryParameters.ProjectId] = "test-project",
                [BigQueryParameters.TestRestEndpoint] = "127.0.0.1:8080",
                [BigQueryParameters.TestStorageEndpoint] = "localhost:8081",
            };

            using var connection = new BigQueryConnection(props);

            Assert.Equal("127.0.0.1:8080", connection.TestRestEndpoint);
            Assert.Equal("localhost:8081", connection.TestStorageEndpoint);
        }

        [Theory]
        [InlineData(BigQueryParameters.TestRestEndpoint)]
        [InlineData(BigQueryParameters.TestStorageEndpoint)]
        public void Constructor_EmptyTestEndpoint_TreatedAsUnset(string parameterName)
        {
            var props = CreateBaseProperties();
            props[parameterName] = string.Empty;

            using var connection = new BigQueryConnection(props);

            Assert.Null(connection.TestRestEndpoint);
            Assert.Null(connection.TestStorageEndpoint);
        }

        public static IEnumerable<object[]> InvalidTestEndpoints()
        {
            string[] badEndpoints =
            {
                "   ",
                "attacker.example.com:8080",
                "attacker.example.com",
                "169.254.169.254:80",
                "10.0.0.1:8080",
                "0.0.0.0:8080",
                "[::]:8080",
                "[::ffff:127.0.0.1]:8080",
                "[::ffff:7f00:1]:8080",
                "[0:0:0:0:0:0:0:1]:8080",
                "localhost.attacker.com:8080",
                "localhost.:8080",
                "127.0.0.1.nip.io:8080",
                "http://127.0.0.1:8080",
                "https://localhost:8080",
                "user:pass@127.0.0.1:8080",
                "127.0.0.1@attacker.com:8080",
                "127.0.0.1:8080/path",
                "127.0.0.1:8080?q=1",
                "127.0.0.1:8080#frag",
                "localhost\\@attacker.com",
                "[::1%25eth0]:8080",
                " 127.0.0.1:8080",
                "127.0.0.1:8080\r\n",
                "2130706433:8080",
                "0x7f000001:8080",
                "0177.0.0.1:8080",
                "127.1:8080",
                "::1",
                "[127.0.0.1]:8080",
                "[localhost]:8080",
                "127.0.0.1:",
                ":8080",
                "127.0.0.1:0",
                "127.0.0.1:080",
                "127.0.0.1:65536",
                "127.0.0.1:abc",
                "[::1]extra",
                "[::1]:8080:9090",
            };

            foreach (string endpoint in badEndpoints)
            {
                yield return new object[] { BigQueryParameters.TestRestEndpoint, endpoint };
                yield return new object[] { BigQueryParameters.TestStorageEndpoint, endpoint };
            }
        }

        [Theory]
        [MemberData(nameof(InvalidTestEndpoints))]
        public void Constructor_InvalidOrNonLoopbackTestEndpoint_ThrowsArgumentException(string parameterName, string endpoint)
        {
            var props = new Dictionary<string, string>
            {
                [BigQueryParameters.AuthenticationType] = BigQueryConstants.MockAuthenticationType,
                [BigQueryParameters.ProjectId] = "test-project",
                [parameterName] = endpoint,
            };

            ArgumentException ex = Assert.Throws<ArgumentException>(() => new BigQueryConnection(props));
            Assert.Contains(parameterName, ex.Message);
        }

        [Theory]
        [InlineData(BigQueryParameters.TestRestEndpoint, BigQueryConstants.ServiceAccountAuthenticationType)]
        [InlineData(BigQueryParameters.TestRestEndpoint, BigQueryConstants.UserAuthenticationType)]
        [InlineData(BigQueryParameters.TestRestEndpoint, BigQueryConstants.EntraIdAuthenticationType)]
        [InlineData(BigQueryParameters.TestRestEndpoint, "")]
        [InlineData(BigQueryParameters.TestRestEndpoint, null)]
        [InlineData(BigQueryParameters.TestStorageEndpoint, BigQueryConstants.ServiceAccountAuthenticationType)]
        [InlineData(BigQueryParameters.TestStorageEndpoint, BigQueryConstants.UserAuthenticationType)]
        [InlineData(BigQueryParameters.TestStorageEndpoint, BigQueryConstants.EntraIdAuthenticationType)]
        [InlineData(BigQueryParameters.TestStorageEndpoint, "")]
        [InlineData(BigQueryParameters.TestStorageEndpoint, null)]
        public void Constructor_TestEndpointWithNonMockAuth_ThrowsArgumentException(string parameterName, string? authType)
        {
            var props = new Dictionary<string, string>
            {
                [BigQueryParameters.ProjectId] = "test-project",
                [parameterName] = "127.0.0.1:8080",
            };

            if (authType != null)
            {
                props[BigQueryParameters.AuthenticationType] = authType;
            }

            ArgumentException ex = Assert.Throws<ArgumentException>(() => new BigQueryConnection(props));
            Assert.Contains(parameterName, ex.Message);
            Assert.Contains(BigQueryConstants.MockAuthenticationType, ex.Message);
        }

        [Theory]
        [InlineData(BigQueryParameters.TestRestEndpoint)]
        [InlineData(BigQueryParameters.TestStorageEndpoint)]
        public void Open_WhenAuthTypeChangedFromMockWithTestEndpoint_ThrowsArgumentException(string parameterName)
        {
            var props = new Dictionary<string, string>
            {
                [BigQueryParameters.AuthenticationType] = BigQueryConstants.MockAuthenticationType,
                [BigQueryParameters.ProjectId] = "test-project",
                [parameterName] = "127.0.0.1:8080",
            };

            using var connection = new BigQueryConnection(props);
            GetPropertiesDictionary(connection)[BigQueryParameters.AuthenticationType] = BigQueryConstants.ServiceAccountAuthenticationType;

            ArgumentException ex = Assert.Throws<ArgumentException>(() => connection.Open());
            Assert.Contains(parameterName, ex.Message);
            Assert.Contains(BigQueryConstants.MockAuthenticationType, ex.Message);
            Assert.Null(connection.Client);
        }

        [Theory]
        [InlineData(BigQueryParameters.TestRestEndpoint, "attacker.example.com:8080")]
        [InlineData(BigQueryParameters.TestStorageEndpoint, "attacker.example.com:8081")]
        public void DatabaseConnect_NonLoopbackTestEndpointOverride_ThrowsArgumentException(string parameterName, string endpoint)
        {
            var dbProperties = new Dictionary<string, string>
            {
                [BigQueryParameters.AuthenticationType] = BigQueryConstants.MockAuthenticationType,
                [BigQueryParameters.ProjectId] = "test-project",
            };

            using var driver = new BigQueryDriver();
            using AdbcDatabase database = driver.Open(dbProperties);

            ArgumentException ex = Assert.Throws<ArgumentException>(() => database.Connect(new Dictionary<string, string>
            {
                [parameterName] = endpoint,
            }));
            Assert.Contains(parameterName, ex.Message);
        }

        #endregion

        #region Universe Domain Credential Validation Tests

        [Theory]
        [InlineData("s3nsapis.fr", false)]
        [InlineData("googleapis.de", false)]
        [InlineData("example.goog", true)]
        public void SetCredential_UserAuth_RejectsNonDefaultUniverseDomain(string universeDomain, bool allowUnknown)
        {
            var properties = new Dictionary<string, string>
            {
                [BigQueryParameters.AuthenticationType] = BigQueryConstants.UserAuthenticationType,
                [BigQueryParameters.ClientId] = "test-client-id",
                [BigQueryParameters.ClientSecret] = "test-client-secret",
                [BigQueryParameters.RefreshToken] = "test-refresh-token",
                [BigQueryParameters.ProjectId] = "test-project",
                [BigQueryParameters.UniverseDomain] = universeDomain,
            };

            if (allowUnknown)
            {
                properties[BigQueryParameters.AllowUnknownUniverseDomain] = "true";
            }

            using var connection = new BigQueryConnection(properties);

            ArgumentException ex = Assert.Throws<ArgumentException>(() => connection.SetCredential());
            Assert.Contains(BigQueryConstants.DefaultUniverseDomain, ex.Message);
            Assert.Null(connection.Credential);
        }

        [Theory]
        [InlineData("googleapis.com", "s3nsapis.fr")]
        [InlineData(null, "s3nsapis.fr")]
        [InlineData("s3nsapis.fr", "googleapis.com")]
        [InlineData("s3nsapis.fr", null)]
        [InlineData("googleapis.de", "s3nsapis.fr")]
        public void SetCredential_ServiceAccount_RejectsMismatchedUniverseDomain(
            string? jsonUniverseDomain,
            string? configuredUniverseDomain)
        {
            var properties = new Dictionary<string, string>
            {
                [BigQueryParameters.AuthenticationType] = BigQueryConstants.ServiceAccountAuthenticationType,
                [BigQueryParameters.JsonCredential] = CreateTestServiceAccountJson(
                    universeDomain: jsonUniverseDomain,
                    includeTokenUri: false),
                [BigQueryParameters.ProjectId] = "test-project",
            };

            if (configuredUniverseDomain != null)
            {
                properties[BigQueryParameters.UniverseDomain] = configuredUniverseDomain;
            }

            using var connection = new BigQueryConnection(properties);

            ArgumentException ex = Assert.Throws<ArgumentException>(() => connection.SetCredential());
            Assert.Contains("does not match the configured universe domain", ex.Message, StringComparison.OrdinalIgnoreCase);
            Assert.Null(connection.Credential);
        }

        [Theory]
        [InlineData(null, null, "googleapis.com")]
        [InlineData("googleapis.com", null, "googleapis.com")]
        [InlineData("googleapis.com", "googleapis.com", "googleapis.com")]
        [InlineData("s3nsapis.fr", "s3nsapis.fr", "s3nsapis.fr")]
        [InlineData("s3nsapis.fr", "S3NSAPIS.FR", "s3nsapis.fr")]
        public void SetCredential_ServiceAccount_AcceptsMatchingUniverseDomain(
            string? jsonUniverseDomain,
            string? configuredUniverseDomain,
            string expectedUniverseDomain)
        {
            var properties = new Dictionary<string, string>
            {
                [BigQueryParameters.AuthenticationType] = BigQueryConstants.ServiceAccountAuthenticationType,
                [BigQueryParameters.JsonCredential] = CreateTestServiceAccountJson(universeDomain: jsonUniverseDomain),
                [BigQueryParameters.ProjectId] = "test-project",
                [BigQueryParameters.Scopes] = "https://www.googleapis.com/auth/bigquery",
            };

            if (configuredUniverseDomain != null)
            {
                properties[BigQueryParameters.UniverseDomain] = configuredUniverseDomain;
            }

            using var connection = new BigQueryConnection(properties);
            connection.SetCredential();

            Assert.NotNull(connection.Credential);
            Assert.Equal(expectedUniverseDomain, connection.Credential!.GetUniverseDomain(), StringComparer.OrdinalIgnoreCase);
        }

        [Fact]
        public void SetCredential_MockAuth_AppliesConfiguredUniverseDomain()
        {
            var properties = new Dictionary<string, string>
            {
                [BigQueryParameters.AuthenticationType] = BigQueryConstants.MockAuthenticationType,
                [BigQueryParameters.ProjectId] = "test-project",
                [BigQueryParameters.UniverseDomain] = "s3nsapis.fr",
            };

            using var connection = new BigQueryConnection(properties);
            connection.SetCredential();

            Assert.NotNull(connection.Credential);
            Assert.Equal("s3nsapis.fr", connection.Credential!.GetUniverseDomain());
        }

        #endregion

        #region Helper Methods

        private static readonly Lazy<string> s_testRsaPrivateKeyPem = new Lazy<string>(GenerateEphemeralPkcs8Pem);

        internal static string CreateTestServiceAccountJson(
            string? universeDomain = null,
            string? tokenUri = null,
            bool includeTokenUri = true,
            string? quotaProjectId = null)
        {
            string effectiveUniverse = universeDomain ?? BigQueryConstants.DefaultUniverseDomain;
            var payload = new Dictionary<string, string>
            {
                ["type"] = "service_account",
                ["project_id"] = "test-project",
                ["private_key_id"] = "test-key-id",
                ["private_key"] = s_testRsaPrivateKeyPem.Value,
                ["client_email"] = "test-sa@test-project.iam.gserviceaccount.com",
                ["client_id"] = "123456789012345678901",
            };

            if (includeTokenUri)
            {
                payload["token_uri"] = tokenUri ?? $"https://oauth2.{effectiveUniverse}/token";
            }

            if (universeDomain != null)
            {
                payload["universe_domain"] = universeDomain;
            }

            if (quotaProjectId != null)
            {
                payload["quota_project_id"] = quotaProjectId;
            }

            return JsonSerializer.Serialize(payload);
        }

        private sealed class CapturedGrpcRequest
        {
            public string? Authorization { get; set; }
            public string? QuotaProject { get; set; }
        }

        private sealed class CapturingGrpcHttpHandler : HttpMessageHandler
        {
            public List<CapturedGrpcRequest> CapturedRequests { get; } = new List<CapturedGrpcRequest>();

            protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
            {
                string? authorization = request.Headers.TryGetValues("authorization", out IEnumerable<string>? authValues) && authValues != null
                    ? authValues.SingleOrDefault()
                    : null;
                string? quotaProject = request.Headers.TryGetValues("x-goog-user-project", out IEnumerable<string>? quotaValues) && quotaValues != null
                    ? quotaValues.SingleOrDefault()
                    : null;

                CapturedRequests.Add(new CapturedGrpcRequest
                {
                    Authorization = authorization,
                    QuotaProject = quotaProject,
                });

                var response = new HttpResponseMessage(HttpStatusCode.OK)
                {
                    Version = new Version(2, 0),
                    Content = new ByteArrayContent(Array.Empty<byte>()),
                };
                response.Content.Headers.ContentType = new MediaTypeHeaderValue("application/grpc");
                response.Headers.Add("grpc-status", "3");
                response.Headers.Add("grpc-message", "Captured by test handler");
                return Task.FromResult(response);
            }
        }

        private static string GenerateEphemeralPkcs8Pem()
        {
            using RSA rsa = RSA.Create();
            rsa.KeySize = 2048;
            RSAParameters p = rsa.ExportParameters(true);

            byte[] pkcs1 = EncodeDerSequence(
                EncodeDerInteger(new byte[] { 0 }),
                EncodeDerInteger(p.Modulus!),
                EncodeDerInteger(p.Exponent!),
                EncodeDerInteger(p.D!),
                EncodeDerInteger(p.P!),
                EncodeDerInteger(p.Q!),
                EncodeDerInteger(p.DP!),
                EncodeDerInteger(p.DQ!),
                EncodeDerInteger(p.InverseQ!));

            // AlgorithmIdentifier: SEQUENCE { OID 1.2.840.113549.1.1.1 (rsaEncryption), NULL }
            byte[] rsaAlgorithmIdentifier = new byte[]
            {
                0x30, 0x0d, 0x06, 0x09, 0x2a, 0x86, 0x48, 0x86,
                0xf7, 0x0d, 0x01, 0x01, 0x01, 0x05, 0x00,
            };

            byte[] pkcs8 = EncodeDerSequence(
                EncodeDerInteger(new byte[] { 0 }),
                rsaAlgorithmIdentifier,
                EncodeDerOctetString(pkcs1));

            string base64 = Convert.ToBase64String(pkcs8, Base64FormattingOptions.InsertLineBreaks);
            return "-----BEGIN " + "PRIVATE KEY-----\n" + base64.Replace("\r\n", "\n") + "\n-----END " + "PRIVATE KEY-----\n";
        }

        private static byte[] EncodeDerSequence(params byte[][] elements)
        {
            using var content = new MemoryStream();
            foreach (byte[] element in elements)
            {
                content.Write(element, 0, element.Length);
            }
            return EncodeDerTag(0x30, content.ToArray());
        }

        private static byte[] EncodeDerOctetString(byte[] data) => EncodeDerTag(0x04, data);

        private static byte[] EncodeDerInteger(byte[] unsignedBigEndian)
        {
            int offset = 0;
            while (offset < unsignedBigEndian.Length - 1 && unsignedBigEndian[offset] == 0)
            {
                offset++;
            }

            int trimmedLength = unsignedBigEndian.Length - offset;
            bool needsLeadingZero = (unsignedBigEndian[offset] & 0x80) != 0;
            byte[] value = new byte[trimmedLength + (needsLeadingZero ? 1 : 0)];
            Buffer.BlockCopy(unsignedBigEndian, offset, value, needsLeadingZero ? 1 : 0, trimmedLength);
            return EncodeDerTag(0x02, value);
        }

        private static byte[] EncodeDerTag(byte tag, byte[] content)
        {
            using var ms = new MemoryStream();
            ms.WriteByte(tag);
            if (content.Length < 0x80)
            {
                ms.WriteByte((byte)content.Length);
            }
            else
            {
                int len = content.Length;
                var lenBytes = new Stack<byte>();
                while (len > 0)
                {
                    lenBytes.Push((byte)(len & 0xff));
                    len >>= 8;
                }
                ms.WriteByte((byte)(0x80 | lenBytes.Count));
                while (lenBytes.Count > 0)
                {
                    ms.WriteByte(lenBytes.Pop());
                }
            }
            ms.Write(content, 0, content.Length);
            return ms.ToArray();
        }

        private Dictionary<string, string> CreateBaseProperties()
        {
            return new Dictionary<string, string>
            {
                ["adbc.bigquery.auth_type"] = "service",
                ["adbc.bigquery.project_id"] = "test-project",
            };
        }

        private T GetPrivateProperty<T>(object obj, string propertyName)
        {
            var property = obj.GetType().GetProperty(propertyName, BindingFlags.NonPublic | BindingFlags.Instance);
            if (property == null)
            {
                throw new ArgumentException($"Property '{propertyName}' not found on type '{obj.GetType().Name}'");
            }
            return (T)property.GetValue(obj)!;
        }

        private Dictionary<string, string> GetPropertiesDictionary(BigQueryConnection connection)
        {
            var propsField = typeof(BigQueryConnection)
                .GetField("properties", BindingFlags.NonPublic | BindingFlags.Instance);
            var propsValue = propsField?.GetValue(connection) as Dictionary<string, string>;
            return propsValue ?? throw new InvalidOperationException("Could not get properties dictionary");
        }

        #endregion
    }
}
