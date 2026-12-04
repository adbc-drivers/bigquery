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
using System.Net.Http;
using System.Reflection;
using System.Security.Cryptography;
using System.Text.Json;
using Apache.Arrow.Adbc;
using Apache.Arrow.Adbc.Telemetry.Traces.Listeners;
using Apache.Arrow.Adbc.Tracing;
using Google.Apis.Auth.OAuth2;
using Google.Cloud.BigQuery.V2;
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

        #region Helper Methods

        private static readonly Lazy<string> s_testRsaPrivateKeyPem = new Lazy<string>(GenerateEphemeralPkcs8Pem);

        private static string CreateTestServiceAccountJson(
            string? universeDomain = null,
            string? tokenUri = null,
            bool includeTokenUri = true)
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

            return JsonSerializer.Serialize(payload);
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
