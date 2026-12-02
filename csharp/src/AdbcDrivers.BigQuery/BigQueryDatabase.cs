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
using Apache.Arrow.Adbc;

namespace AdbcDrivers.BigQuery
{
    /// <summary>
    /// BigQuery-specific implementation of <see cref="AdbcDatabase"/>
    /// </summary>
    public class BigQueryDatabase : AdbcDatabase
    {
        readonly IReadOnlyDictionary<string, string> properties;

        public BigQueryDatabase(IReadOnlyDictionary<string, string> properties)
        {
            this.properties = CopyProperties(properties);
        }

        public override AdbcConnection Connect(IReadOnlyDictionary<string, string>? properties)
        {
            IReadOnlyDictionary<string, string> mergedProperties = MergeProperties(this.properties, properties);
            BigQueryConnection connection = new BigQueryConnection(mergedProperties);
            try
            {
                connection.Open();
                ApplyInitialConnectionOptions(connection, mergedProperties);
                return connection;
            }
            catch
            {
                connection.Dispose();
                throw;
            }
        }

        private static Dictionary<string, string> CopyProperties(IReadOnlyDictionary<string, string>? source)
        {
            Dictionary<string, string> copy = new Dictionary<string, string>();
            if (source != null)
            {
                foreach (KeyValuePair<string, string> kvp in source)
                {
                    copy[kvp.Key] = kvp.Value;
                }
            }
            return copy;
        }

        private static IReadOnlyDictionary<string, string> MergeProperties(
            IReadOnlyDictionary<string, string> baseProperties,
            IReadOnlyDictionary<string, string>? overrides)
        {
            if (overrides == null || overrides.Count == 0)
            {
                return baseProperties;
            }

            Dictionary<string, string> merged = CopyProperties(baseProperties);
            foreach (KeyValuePair<string, string> kvp in overrides)
            {
                merged[kvp.Key] = kvp.Value;
            }
            return merged;
        }

        private static void ApplyInitialConnectionOptions(
            BigQueryConnection connection,
            IReadOnlyDictionary<string, string> mergedProperties)
        {
            if (mergedProperties.TryGetValue(AdbcOptions.Connection.Autocommit, out string? autoCommitValue))
            {
                bool autoCommit;
                try
                {
                    autoCommit = AdbcOptions.GetEnabled(autoCommitValue);
                }
                catch (NotSupportedException ex)
                {
                    throw new AdbcException(
                        $"Unsupported value '{autoCommitValue}' for option '{AdbcOptions.Connection.Autocommit}'.",
                        AdbcStatusCode.InvalidArgument,
                        ex);
                }

                if (!autoCommit)
                {
                    connection.AutoCommit = false;
                }
            }
        }
    }
}
