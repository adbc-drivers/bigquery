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
using System.Threading.Tasks;
using Google.Api.Gax.Grpc;
using Google.Apis.Auth.OAuth2;
using Google.Cloud.BigQuery.Storage.V1;
using Grpc.Core;

namespace AdbcDrivers.BigQuery
{
    /// <summary>
    /// Manages a <see cref="BigQueryReadClient"/> that is protected by a token.
    /// </summary>
    internal class TokenProtectedReadClientManger : ITokenProtectedResource
    {
        BigQueryReadClient bigQueryReadClient;
        readonly string? endpoint;
        readonly ProxyConfiguration? proxyConfiguration;
        readonly string? universeDomain;
        readonly string? userAgent;
        readonly string? quotaProject;
        readonly GrpcAdapter? grpcAdapterOverride;

        public TokenProtectedReadClientManger(
            GoogleCredential credential,
            string? testEndpoint = null,
            ProxyConfiguration? proxyConfiguration = null,
            string? universeDomain = null,
            string? userAgent = null,
            string? quotaProject = null,
            GrpcAdapter? grpcAdapterOverride = null)
        {
            this.endpoint = testEndpoint;
            this.proxyConfiguration = proxyConfiguration;
            this.universeDomain = universeDomain;
            this.userAgent = userAgent;
            this.quotaProject = string.IsNullOrEmpty(quotaProject) ? null : quotaProject;
            this.grpcAdapterOverride = grpcAdapterOverride;
            UpdateCredential(credential);

            if (bigQueryReadClient == null)
            {
                throw new InvalidOperationException("could not create a read client");
            }
        }

        public BigQueryReadClient ReadClient => bigQueryReadClient;

        public void UpdateCredential(GoogleCredential? credential)
        {
            if (credential == null)
            {
                throw new ArgumentNullException(nameof(credential));
            }

            BigQueryReadClientBuilder readClientBuilder = new BigQueryReadClientBuilder();

            if (!string.IsNullOrWhiteSpace(userAgent))
            {
                // Use CallSettings instead of readClientBuilder.UserAgent because GAX's
                // GrpcNetClientAdapter ignores ClientBuilderBase.UserAgent (PrimaryUserAgent).
                readClientBuilder.Settings = new BigQueryReadSettings
                {
                    CallSettings = CallSettings.FromHeader("user-agent", userAgent)
                };
            }

            GrpcAdapter? grpcAdapter = grpcAdapterOverride ?? ProxyManager.CreateGrpcAdapter(proxyConfiguration);
            if (grpcAdapter != null)
            {
                readClientBuilder.GrpcAdapter = grpcAdapter;
            }

            if (!string.IsNullOrEmpty(endpoint))
            {
                readClientBuilder.Endpoint = endpoint;
                readClientBuilder.ChannelCredentials = ChannelCredentials.Insecure;
            }
            else
            {
                readClientBuilder.Credential = quotaProject != null
                    ? credential.CreateWithQuotaProject(quotaProject)
                    : credential;

                if (universeDomain != null)
                {
                    // Connects to bigquerystorage.{universe} instead of the googleapis.com default.
                    readClientBuilder.UniverseDomain = universeDomain;
                }
            }

            this.bigQueryReadClient = readClientBuilder.Build();
        }

        public Func<Task>? UpdateToken { get; set; }

        public bool TokenRequiresUpdate(Exception ex) => BigQueryUtils.TokenRequiresUpdate(ex);
    }
}
