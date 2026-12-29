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
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Net.Sockets;
using System.Runtime.InteropServices;
using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;
using System.Threading.Tasks;
using Apache.Arrow;
using Apache.Arrow.Adbc;
using Apache.Arrow.Adbc.Extensions;
using Apache.Arrow.Adbc.Telemetry.Traces.Listeners;
using Apache.Arrow.Adbc.Telemetry.Traces.Listeners.FileListener;
using Apache.Arrow.Adbc.Tracing;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using Google;
using Google.Api.Gax;
using Google.Apis.Auth.OAuth2;
using Google.Apis.Bigquery.v2.Data;
using Google.Apis.Json;
using Google.Cloud.BigQuery.V2;

namespace AdbcDrivers.BigQuery
{
    /// <summary>
    /// BigQuery-specific implementation of <see cref="AdbcConnection"/>
    /// </summary>
    public class BigQueryConnection : TracingConnection, ITokenProtectedResource
    {
        readonly Dictionary<string, string> properties;
        readonly HttpClient httpClient;
        private readonly ProxyConfiguration? _proxyConfiguration;
        private readonly object _clientTimeoutLock = new object();
        private string? _sessionId;
        private bool _disposed;
        const string ClassName = nameof(BigQueryConnection);
        const string infoDriverName = "ADBC BigQuery Driver";
        const string infoVendorName = "BigQuery";
        // Note: this needs to be set before the constructor runs
        private readonly string _traceInstanceId = Guid.NewGuid().ToString("N");
        private readonly FileActivityListener? _fileActivityListener;
        private string? _tracesLocation;

        private static readonly ConcurrentDictionary<string, byte> s_activeTraceInstanceIds =
            new ConcurrentDictionary<string, byte>(StringComparer.OrdinalIgnoreCase);

        private static readonly Regex ScopedTraceFilePattern = new Regex(
            @"\A" + Regex.Escape(BigQueryUtils.BigQueryAssemblyName) + @"-(?<instance>[0-9a-f]{32})-trace-\d{4}-\d{2}-\d{2}-\d{2}-\d{2}-\d{2}-\d{6}-(?<pid>\d+)\.log\z",
            RegexOptions.IgnoreCase | RegexOptions.CultureInvariant,
            TimeSpan.FromMilliseconds(100));

#if NET5_0_OR_GREATER
        private static readonly Lazy<int> s_currentProcessId = new Lazy<int>(() => Environment.ProcessId, isThreadSafe: true);
#else
        private static readonly Lazy<int> s_currentProcessId = new Lazy<int>(() =>
        {
            using Process process = Process.GetCurrentProcess();
            return process.Id;
        }, isThreadSafe: true);
#endif

        private readonly string infoDriverArrowVersion = BigQueryUtils.GetAssemblyVersion(typeof(IArrowArray));

        // The universe domain is interpolated into service hostnames, so only accept a bare domain name.
        private static readonly Regex UniverseDomainPattern = new Regex(
            @"\A(?=.{1,253}\z)[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?(?:\.[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?)+\z",
            RegexOptions.CultureInvariant,
            TimeSpan.FromMilliseconds(100));

        private static readonly TimeSpan SearchPatternMatchTimeout = TimeSpan.FromSeconds(1);
        private const int MaxSearchPatternLength = 4096;

        readonly AdbcInfoCode[] infoSupportedCodes = new[] {
            AdbcInfoCode.DriverName,
            AdbcInfoCode.DriverVersion,
            AdbcInfoCode.DriverArrowVersion,
            AdbcInfoCode.VendorName
        };

        public BigQueryConnection(IReadOnlyDictionary<string, string> properties) : base(properties)
        {
            try
            {
                if (properties == null)
                {
                    this.properties = new Dictionary<string, string>();
                }
                else
                {
                    this.properties = properties.ToDictionary(k => k.Key, v => v.Value);
                }

                if (this.properties.TryGetValue(BigQueryParameters.LargeDecimalsAsString, out string? sLargeDecimalsAsString) &&
                    bool.TryParse(sLargeDecimalsAsString, out bool largeDecimalsAsString))
                {
                    this.properties[BigQueryParameters.LargeDecimalsAsString] = largeDecimalsAsString.ToString();
                }
                else if (sLargeDecimalsAsString != null)
                {
                    throw new ArgumentException($"The value '{sLargeDecimalsAsString}' for parameter '{BigQueryParameters.LargeDecimalsAsString}' is not a valid boolean.");
                }
                else
                {
                    this.properties[BigQueryParameters.LargeDecimalsAsString] = BigQueryConstants.TreatLargeDecimalAsString;
                }

                if (this.properties.TryGetValue(BigQueryParameters.MaximumRetryAttempts, out string? sRetryAttempts) &&
                    int.TryParse(sRetryAttempts, out int retries) && retries >= 0)
                {
                    MaxRetryAttempts = retries;
                }
                else if (sRetryAttempts != null)
                {
                    throw new ArgumentException($"The value '{sRetryAttempts}' for parameter '{BigQueryParameters.MaximumRetryAttempts}' is not a valid non-negative integer.");
                }

                if (this.properties.TryGetValue(BigQueryParameters.RetryDelayMs, out string? sRetryDelay) &&
                    int.TryParse(sRetryDelay, out int delay) && delay >= 0)
                {
                    RetryDelayMs = delay;
                }
                else if (sRetryDelay != null)
                {
                    throw new ArgumentException($"The value '{sRetryDelay}' for parameter '{BigQueryParameters.RetryDelayMs}' is not a valid non-negative integer.");
                }

                if (this.properties.TryGetValue(BigQueryParameters.DefaultClientLocation, out string? location) &&
                    !string.IsNullOrEmpty(location) &&
                    BigQueryConstants.ValidLocations.Any(l => l.Equals(location, StringComparison.OrdinalIgnoreCase)))
                {
                    DefaultClientLocation = location;
                }
                else if (location != null)
                {
                    throw new ArgumentException($"The value '{location}' for parameter '{BigQueryParameters.DefaultClientLocation}' is not a valid BigQuery location.");
                }

                if (this.properties.TryGetValue(BigQueryParameters.GetQueryResultsOptionsTimeout, out string? sQueryResultsTimeout) &&
                    int.TryParse(sQueryResultsTimeout, out int parsedQueryResultsTimeout) && parsedQueryResultsTimeout > 0)
                {
                    QueryResultsTimeout = TimeSpan.FromSeconds(parsedQueryResultsTimeout);
                }
                else if (sQueryResultsTimeout != null)
                {
                    throw new ArgumentException($"The value '{sQueryResultsTimeout}' for parameter '{BigQueryParameters.GetQueryResultsOptionsTimeout}' is not a valid positive integer.");
                }

                if (this.properties.TryGetValue(BigQueryParameters.ClientTimeout, out string? sClientTimeout) &&
                    int.TryParse(sClientTimeout, out int parsedClientTimeout) && parsedClientTimeout > 0)
                {
                    ClientTimeout = TimeSpan.FromSeconds(parsedClientTimeout);
                }
                else if (sClientTimeout != null)
                {
                    throw new ArgumentException($"The value '{sClientTimeout}' for parameter '{BigQueryParameters.ClientTimeout}' is not a valid positive integer.");
                }

                if (this.properties.TryGetValue(BigQueryParameters.TestRestEndpoint, out string? restEndpoint) &&
                    !string.IsNullOrEmpty(restEndpoint))
                {
                    ValidateTestEndpoint(restEndpoint, BigQueryParameters.TestRestEndpoint);
                    ValidateMockAuthForTestEndpoint(BigQueryParameters.TestRestEndpoint);
                    TestRestEndpoint = restEndpoint;
                }

                if (this.properties.TryGetValue(BigQueryParameters.TestStorageEndpoint, out string? storageEndpoint) &&
                    !string.IsNullOrEmpty(storageEndpoint))
                {
                    ValidateTestEndpoint(storageEndpoint, BigQueryParameters.TestStorageEndpoint);
                    ValidateMockAuthForTestEndpoint(BigQueryParameters.TestStorageEndpoint);
                    TestStorageEndpoint = storageEndpoint;
                }

                if (this.properties.TryGetValue(BigQueryParameters.AllowUnknownUniverseDomain, out string? sAllowUnknown) &&
                    bool.TryParse(sAllowUnknown, out bool allowUnknown))
                {
                    AllowUnknownUniverseDomain = allowUnknown;
                }

                if (this.properties.TryGetValue(BigQueryParameters.UniverseDomain, out string? universeDomain) &&
                    !string.IsNullOrEmpty(universeDomain))
                {
                    if (!UniverseDomainPattern.IsMatch(universeDomain))
                    {
                        throw new ArgumentException($"The value '{universeDomain}' for parameter '{BigQueryParameters.UniverseDomain}' is not a valid domain name, such as 'googleapis.com' or 's3nsapis.fr'.");
                    }

                    // Credentials are sent to hosts under the universe domain, so a spoofed domain would
                    // capture them. Unknown domains have to be allowed explicitly by a second parameter.
                    if (!BigQueryConstants.KnownUniverseDomains.Contains(universeDomain, StringComparer.OrdinalIgnoreCase) &&
                        !AllowUnknownUniverseDomain)
                    {
                        throw new ArgumentException($"The value '{universeDomain}' for parameter '{BigQueryParameters.UniverseDomain}' is not a known universe domain ({string.Join(", ", BigQueryConstants.KnownUniverseDomains)}). Set '{BigQueryParameters.AllowUnknownUniverseDomain}' to 'true' to use it anyway.");
                    }

                    UniverseDomain = universeDomain;
                }

                _proxyConfiguration = ProxyManager.CreateProxyConfiguration(this.properties);

                TryInitTracerProvider(out _fileActivityListener);

                this.httpClient = ProxyManager.CreateHttpClient(_proxyConfiguration);

                this.properties.TryGetValue(BigQueryParameters.CustomUserAgent, out string? customUserAgent);
                DriverUserAgent = BigQueryUtils.GetDriverUserAgent(customUserAgent);
                if (!this.httpClient.DefaultRequestHeaders.UserAgent.TryParseAdd(DriverUserAgent))
                {
                    this.httpClient.DefaultRequestHeaders.TryAddWithoutValidation("User-Agent", DriverUserAgent);
                }

                if (this.properties.TryGetValue(AdbcOptions.Telemetry.TraceParent, out string? traceParent) &&
                    !string.IsNullOrWhiteSpace(traceParent))
                {
                    this.SetTraceParent(traceParent);
                }
            }
            catch
            {
                Dispose();
                throw;
            }
        }

        /// <summary>
        /// Determines whether SQL query text (<c>db.query.text</c>) should be recorded on tracing activities.
        /// </summary>
        /// <remarks>
        /// Disabled by default because <see cref="Activity"/> tags are visible to all listeners attached in the process
        /// (including external OpenTelemetry exporters). Set the host environment variable
        /// <see cref="BigQueryConstants.TraceQueryTextEnvironmentVariable"/> to <c>true</c> to opt in.
        /// </remarks>
        internal bool IsSafeToTrace => IsQueryTextTracingEnabled();

        internal static bool IsQueryTextTracingEnabled()
        {
            string? value = Environment.GetEnvironmentVariable(BigQueryConstants.TraceQueryTextEnvironmentVariable);
            return bool.TryParse(value, out bool enabled) && enabled;
        }

        internal bool CreateLargeResultsDataset { get; private set; } = true;

        /// <summary>
        /// The function to call when updating the token.
        /// </summary>
        public Func<Task>? UpdateToken { get; set; }

        internal string DriverName => infoDriverName;

        internal BigQueryClient? Client { get; private set; }

        /// <summary>
        /// The active BigQuery session ID when autocommit is disabled, or null when in autocommit mode.
        /// Used by <see cref="BigQueryStatement"/> to attach queries to the active session/transaction.
        /// </summary>
        internal string? SessionId => _sessionId;

        internal GoogleCredential? Credential { get; private set; }

        internal int MaxRetryAttempts { get; private set; } = 5;

        internal int RetryDelayMs { get; private set; } = 200;

        // if this value is null, the BigQuery API chooses the location (typically the `US` multi-region)
        internal string? DefaultClientLocation { get; private set; }

        /// <summary>
        /// The parsed GetQueryResultsOptions timeout, or null if not set by the user.
        /// When null, BigQuery uses its server-side default of 5 minutes.
        /// </summary>
        internal TimeSpan? QueryResultsTimeout { get; private set; }

        /// <summary>
        /// The parsed client (HTTP) timeout, or null if not set by the user.
        /// </summary>
        internal TimeSpan? ClientTimeout { get; private set; }

        internal bool IncludePublicProjectIds { get; private set; } = false;

        internal string? TestRestEndpoint { get; private set; }

        internal string? TestStorageEndpoint { get; private set; }

        /// <summary>
        /// The universe domain explicitly configured by the caller, or null to use the default.
        /// </summary>
        internal string? UniverseDomain { get; private set; }

        internal bool AllowUnknownUniverseDomain { get; private set; }

        internal string EffectiveUniverseDomain => UniverseDomain ?? BigQueryConstants.DefaultUniverseDomain;

        /// <summary>
        /// The Security Token Service endpoint of the effective universe, e.g. https://sts.s3nsapis.fr/v1/token.
        /// </summary>
        internal string StsTokenEndpoint => string.Format(
            CultureInfo.InvariantCulture,
            BigQueryConstants.StsTokenEndpointFormat,
            EffectiveUniverseDomain);

        internal ProxyConfiguration? ProxyConfiguration => _proxyConfiguration;

        internal string DriverUserAgent { get; private set; }

        internal string? BillingProjectId =>
            this.properties.TryGetValue(BigQueryParameters.BillingProjectId, out string? billingProjectId) &&
            !string.IsNullOrEmpty(billingProjectId)
                ? billingProjectId
                : null;

        internal string? ProjectId
        {
            get
            {
                if (Client != null) return Client.ProjectId;
                properties.TryGetValue(BigQueryParameters.ProjectId, out string? pid);
                return pid;
            }
        }

        public override AdbcStatement BulkIngest(string targetTableName, BulkIngestMode mode)
        {
            return BulkIngest(null, null, targetTableName, mode, false);
        }

        public override AdbcStatement BulkIngest(string? targetCatalog, string? targetDbSchema, string targetTableName, BulkIngestMode mode, bool isTemporary)
        {
            if (isTemporary)
                throw AdbcException.NotImplemented("Temporary table bulk ingest is not supported for BigQuery");

            var statement = new BigQueryStatement(this);
            statement.SetBulkIngest(targetCatalog, targetDbSchema, targetTableName, mode);
            return statement;
        }

        public override string AssemblyVersion => BigQueryUtils.BigQueryAssemblyVersion;

        public override string AssemblyName => BigQueryUtils.BigQueryAssemblyName;

        private bool TryInitTracerProvider(out FileActivityListener? fileActivityListener)
        {
            properties.TryGetValue(ListenersOptions.Exporter, out string? exporterOption);
            properties.TryGetValue(ListenersOptions.AdbcFile.Location, out string? adbcFileLocation);
            properties.TryGetValue(ListenersOptions.AdbcFile.MaxTraceFileSizeKb, out string? maxTraceFileSizeKbOption);
            properties.TryGetValue(ListenersOptions.AdbcFile.MaxTraceFiles, out string? maxTraceFilesOption);

            long maxTraceFileSizeKb = ParseMaxTraceFileSizeKb(maxTraceFileSizeKbOption);
            int maxTraceFiles = ParseMaxTraceFiles(maxTraceFilesOption);

            string? effectiveExporter = string.IsNullOrWhiteSpace(exporterOption)
                ? Environment.GetEnvironmentVariable(ListenersOptions.Environment.Exporter)
                : exporterOption;
            bool isAdbcFileExporter = string.Equals(
                effectiveExporter,
                ListenersOptions.Exporters.AdbcFile,
                StringComparison.OrdinalIgnoreCase);

            string? validatedLocation = null;
            if (!string.IsNullOrEmpty(adbcFileLocation))
            {
                validatedLocation = ResolveValidatedTracesLocation(adbcFileLocation);
            }
            else if (isAdbcFileExporter)
            {
                validatedLocation = ResolveValidatedTracesLocation(null);
            }

            if (!isAdbcFileExporter)
            {
                fileActivityListener = null;
                return false;
            }

            // Scope the trace file base name to this connection instance so file rotation
            // only removes files produced by this connection while active.
            string traceFileBaseName = $"{AssemblyName}-{_traceInstanceId}";
            s_activeTraceInstanceIds[_traceInstanceId] = 0;

            // This listener will only listen for activity from this specific connection instance.
            bool shouldListenTo(ActivitySource source) => source.Tags?.Any(t => ReferenceEquals(t.Key, _traceInstanceId)) == true;
            bool activated = FileActivityListener.TryActivateFileListener(
                traceFileBaseName,
                exporterOption,
                out fileActivityListener,
                shouldListenTo: shouldListenTo,
                tracesLocation: validatedLocation,
                maxTraceFileSizeKb: maxTraceFileSizeKb,
                maxTraceFiles: maxTraceFiles);

            if (activated)
            {
                _tracesLocation = validatedLocation;
                if (!string.IsNullOrEmpty(validatedLocation))
                {
                    TryPruneClosedConnectionTraceFiles(validatedLocation!);
                }
            }
            else
            {
                s_activeTraceInstanceIds.TryRemove(_traceInstanceId, out _);
            }

            return activated;
        }

        private readonly struct TraceFileEntry
        {
            public TraceFileEntry(FileInfo file, string instanceId, int processId)
            {
                File = file;
                InstanceId = instanceId;
                ProcessId = processId;
            }

            public FileInfo File { get; }
            public string InstanceId { get; }
            public int ProcessId { get; }
        }

        private static void TryPruneClosedConnectionTraceFiles(string tracesLocation)
        {
            try
            {
                PruneClosedConnectionTraceFiles(tracesLocation, BigQueryConstants.MaxAllowedTraceFiles);
            }
            catch
            {
                // Best-effort cleanup of closed connections' trace files.
            }
        }

        /// <summary>
        /// Enforces bounded retention for trace files left behind by closed connections in
        /// <paramref name="tracesLocation"/>, deleting the oldest inactive files beyond
        /// <paramref name="maxRetainedFiles"/> while preserving active writers' files and unrelated files.
        /// </summary>
        internal static void PruneClosedConnectionTraceFiles(string tracesLocation, int maxRetainedFiles)
        {
            if (maxRetainedFiles < 0 || !Directory.Exists(tracesLocation))
            {
                return;
            }

            DirectoryInfo directory = new DirectoryInfo(tracesLocation);
            string searchPattern = $"{BigQueryUtils.BigQueryAssemblyName}-*-trace-*.log";
            var matchedFiles = new List<TraceFileEntry>();

            foreach (FileInfo file in directory.EnumerateFiles(searchPattern, SearchOption.TopDirectoryOnly))
            {
                Match match = ScopedTraceFilePattern.Match(file.Name);
                if (!match.Success)
                {
                    continue;
                }

                if (!int.TryParse(match.Groups["pid"].Value, NumberStyles.None, CultureInfo.InvariantCulture, out int pid))
                {
                    continue;
                }

                matchedFiles.Add(new TraceFileEntry(file, match.Groups["instance"].Value, pid));
            }

            if (matchedFiles.Count <= maxRetainedFiles)
            {
                return;
            }

            int currentPid = s_currentProcessId.Value;
            var externalProcessAlive = new Dictionary<int, bool>();
            var closedFiles = new List<FileInfo>();

            foreach (TraceFileEntry entry in matchedFiles)
            {
                if (IsTraceFileFromActiveWriter(entry.InstanceId, entry.ProcessId, currentPid, externalProcessAlive))
                {
                    continue;
                }

                closedFiles.Add(entry.File);
            }

            if (closedFiles.Count <= maxRetainedFiles)
            {
                return;
            }

            List<FileInfo> orderedClosedFiles = closedFiles
                .OrderByDescending(f => f.LastWriteTimeUtc.Ticks)
                .ThenByDescending(f => f.Name, StringComparer.Ordinal)
                .ToList();

            for (int i = orderedClosedFiles.Count - 1; i >= maxRetainedFiles; i--)
            {
                try
                {
                    orderedClosedFiles[i].Delete();
                }
                catch (IOException)
                {
                    // Ignore files concurrently locked or removed by another writer/pruner.
                }
                catch (UnauthorizedAccessException)
                {
                    // Ignore files locked or owned by another user/process.
                }
            }
        }

        private static bool IsTraceFileFromActiveWriter(
            string instanceId,
            int pid,
            int currentPid,
            Dictionary<int, bool> externalProcessAlive)
        {
            if (pid == currentPid)
            {
                return s_activeTraceInstanceIds.ContainsKey(instanceId);
            }

            if (externalProcessAlive.TryGetValue(pid, out bool isAlive))
            {
                return isAlive;
            }

            isAlive = IsProcessAlive(pid);
            externalProcessAlive[pid] = isAlive;
            return isAlive;
        }

        private static bool IsProcessAlive(int pid)
        {
            try
            {
                using Process process = Process.GetProcessById(pid);
                return !process.HasExited;
            }
            catch (ArgumentException)
            {
                // Process with this PID is not running.
                return false;
            }
            catch
            {
                // Treat as active if process status cannot be queried.
                return true;
            }
        }

        internal static string GetDefaultTracesLocation() =>
            new DirectoryInfo(
                Path.Combine(
                    Environment.GetFolderPath(Environment.SpecialFolder.LocalApplicationData),
                    "Apache.Arrow.Adbc",
                    "Traces")).FullName;

        internal static long ParseMaxTraceFileSizeKb(string? value)
        {
            if (string.IsNullOrEmpty(value))
            {
                return FileActivityListener.MaxFileSizeKbDefault;
            }

            if (!long.TryParse(value, NumberStyles.Integer, CultureInfo.InvariantCulture, out long parsed) ||
                parsed < 1 ||
                parsed > BigQueryConstants.MaxAllowedTraceFileSizeKb)
            {
                throw new ArgumentException(
                    $"The value '{value}' for parameter '{ListenersOptions.AdbcFile.MaxTraceFileSizeKb}' must be an integer between 1 and {BigQueryConstants.MaxAllowedTraceFileSizeKb}.");
            }

            return parsed;
        }

        internal static int ParseMaxTraceFiles(string? value)
        {
            if (string.IsNullOrEmpty(value))
            {
                return FileActivityListener.MaxTraceFilesDefault;
            }

            if (!int.TryParse(value, NumberStyles.Integer, CultureInfo.InvariantCulture, out int parsed) ||
                parsed < 1 ||
                parsed > BigQueryConstants.MaxAllowedTraceFiles)
            {
                throw new ArgumentException(
                    $"The value '{value}' for parameter '{ListenersOptions.AdbcFile.MaxTraceFiles}' must be an integer between 1 and {BigQueryConstants.MaxAllowedTraceFiles}.");
            }

            return parsed;
        }

        internal static string ResolveValidatedTracesLocation(string? configuredLocation, string? defaultTracesRoot = null)
        {
            string baseRoot = NormalizeDirectoryPath(defaultTracesRoot ?? GetDefaultTracesLocation());

            if (configuredLocation == null)
            {
                ValidateNoReparsePointsOrNonDirectories(baseRoot, baseRoot, baseRoot);
                return baseRoot;
            }

            if (string.IsNullOrWhiteSpace(configuredLocation) ||
                configuredLocation.IndexOf('\0') >= 0 ||
                configuredLocation.IndexOfAny(Path.GetInvalidPathChars()) >= 0)
            {
                throw new ArgumentException(
                    $"The value '{configuredLocation}' for parameter '{ListenersOptions.AdbcFile.Location}' is not a valid directory path.");
            }

            // Reject parent-directory traversal segments before normalization, even when
            // normalization would land back inside the traces root (e.g. "../Traces/child" or "child/../other").
            string[] rawSegments = configuredLocation.Split(new[] { '/', '\\' }, StringSplitOptions.None);
            if (rawSegments.Any(segment => segment.Equals("..", StringComparison.Ordinal)))
            {
                throw new ArgumentException(
                    $"The value '{configuredLocation}' for parameter '{ListenersOptions.AdbcFile.Location}' cannot contain parent directory traversal segments ('..').");
            }

            string candidate;
            try
            {
                string combined = Path.IsPathRooted(configuredLocation)
                    ? configuredLocation
                    : Path.Combine(baseRoot, configuredLocation);
                candidate = NormalizeDirectoryPath(combined);
            }
            catch (Exception ex) when (ex is ArgumentException || ex is NotSupportedException || ex is PathTooLongException)
            {
                throw new ArgumentException(
                    $"The value '{configuredLocation}' for parameter '{ListenersOptions.AdbcFile.Location}' is not a valid directory path.",
                    ex);
            }

            StringComparison pathComparison = RuntimeInformation.IsOSPlatform(OSPlatform.Windows)
                ? StringComparison.OrdinalIgnoreCase
                : StringComparison.Ordinal;

            string rootWithSeparator = baseRoot.EndsWith(Path.DirectorySeparatorChar.ToString(), StringComparison.Ordinal)
                ? baseRoot
                : baseRoot + Path.DirectorySeparatorChar;

            if (!candidate.Equals(baseRoot, pathComparison) &&
                !candidate.StartsWith(rootWithSeparator, pathComparison))
            {
                throw new ArgumentException(
                    $"The value '{configuredLocation}' for parameter '{ListenersOptions.AdbcFile.Location}' must be within the default traces directory '{baseRoot}'.");
            }

            ValidateNoReparsePointsOrNonDirectories(baseRoot, candidate, configuredLocation);
            return candidate;
        }

        private static string NormalizeDirectoryPath(string path)
        {
            string fullPath = Path.GetFullPath(path);
            string? pathRoot = Path.GetPathRoot(fullPath);
            if (string.IsNullOrEmpty(pathRoot) || fullPath.Equals(pathRoot, StringComparison.Ordinal))
            {
                return fullPath;
            }

            return fullPath.TrimEnd(Path.DirectorySeparatorChar, Path.AltDirectorySeparatorChar);
        }

        private static void ValidateNoReparsePointsOrNonDirectories(string baseRoot, string candidate, string configuredLocation)
        {
            if (TryGetFileAttributes(baseRoot, out FileAttributes rootAttributes))
            {
                ValidateDirectorySegmentAttributes(rootAttributes, configuredLocation);
            }
            else
            {
                return;
            }

            if (candidate.Length <= baseRoot.Length)
            {
                return;
            }

            string rootWithSeparator = baseRoot.EndsWith(Path.DirectorySeparatorChar.ToString(), StringComparison.Ordinal)
                ? baseRoot
                : baseRoot + Path.DirectorySeparatorChar;

            string relativePath = candidate.Substring(rootWithSeparator.Length);
            string[] segments = relativePath.Split(
                new[] { Path.DirectorySeparatorChar, Path.AltDirectorySeparatorChar },
                StringSplitOptions.RemoveEmptyEntries);

            string current = baseRoot;
            foreach (string segment in segments)
            {
                current = Path.Combine(current, segment);
                if (!TryGetFileAttributes(current, out FileAttributes attributes))
                {
                    break;
                }

                ValidateDirectorySegmentAttributes(attributes, configuredLocation);
            }
        }

        private static void ValidateDirectorySegmentAttributes(FileAttributes attributes, string configuredLocation)
        {
            if ((attributes & FileAttributes.ReparsePoint) != 0)
            {
                throw new ArgumentException(
                    $"The value '{configuredLocation}' for parameter '{ListenersOptions.AdbcFile.Location}' cannot traverse a symbolic link or reparse point.");
            }

            if ((attributes & FileAttributes.Directory) == 0)
            {
                throw new ArgumentException(
                    $"The value '{configuredLocation}' for parameter '{ListenersOptions.AdbcFile.Location}' must refer to a directory.");
            }
        }

        private static bool TryGetFileAttributes(string path, out FileAttributes attributes)
        {
            try
            {
                attributes = File.GetAttributes(path);
                return true;
            }
            catch (FileNotFoundException)
            {
                attributes = default;
                return false;
            }
            catch (DirectoryNotFoundException)
            {
                attributes = default;
                return false;
            }
        }

        public override IEnumerable<KeyValuePair<string, object?>>? GetActivitySourceTags(IReadOnlyDictionary<string, string> properties)
        {
            IEnumerable<KeyValuePair<string, object?>>? tags = base.GetActivitySourceTags(properties);
            tags ??= [];
            tags = tags.Concat([new(_traceInstanceId, null)]);
            return tags;
        }

        /// <summary>
        /// Calculates the effective client timeout based on the configured values.
        /// If ClientTimeout is less than the effective query results timeout + 30 seconds,
        /// it will be adjusted to ensure the HTTP layer doesn't timeout before BigQuery responds.
        /// </summary>
        /// <remarks>
        /// The effective query results timeout is the user-configured <see cref="QueryResultsTimeout"/>,
        /// or BigQuery's server-side default of 5 minutes (300 seconds) when not set.
        /// This ensures the client timeout calculation is correct regardless of whether the user
        /// explicitly sets a query results timeout.
        /// </remarks>
        /// <param name="activity">Optional tracing activity for diagnostic logging.</param>
        /// <returns>The effective client timeout, or null if no timeout should be set.</returns>
        internal TimeSpan? CalculateClientTimeout(Activity? activity = null)
        {
            const int TimeoutBufferSeconds = 30;

            // Use the user-configured value, or BigQuery's server-side default of 5 minutes.
            int queryResultsTimeoutSeconds = QueryResultsTimeout.HasValue
                ? (int)QueryResultsTimeout.Value.TotalSeconds
                : BigQueryConstants.DefaultQueryResultsTimeoutSeconds;

            if (ClientTimeout.HasValue)
            {
                int clientTimeoutSeconds = (int)ClientTimeout.Value.TotalSeconds;
                int minimumClientTimeout = queryResultsTimeoutSeconds + TimeoutBufferSeconds;
                if (clientTimeoutSeconds < minimumClientTimeout)
                {
                    clientTimeoutSeconds = minimumClientTimeout;
                    activity?.AddBigQueryTag("client.timeout.adjusted_for_query_results_timeout", true);
                }
                activity?.AddBigQueryParameterTag(BigQueryParameters.ClientTimeout, clientTimeoutSeconds);
                return TimeSpan.FromSeconds(clientTimeoutSeconds);
            }
            else if (QueryResultsTimeout.HasValue)
            {
                // User set query results timeout but not client timeout;
                // auto-set client timeout to ensure it doesn't expire first.
                int minimumClientTimeout = queryResultsTimeoutSeconds + TimeoutBufferSeconds;
                activity?.AddBigQueryTag("client.timeout.set_from_query_results_timeout", true);
                activity?.AddBigQueryParameterTag(BigQueryParameters.ClientTimeout, minimumClientTimeout);
                return TimeSpan.FromSeconds(minimumClientTimeout);
            }

            return null;
        }

        /// <summary>
        /// Ensures that the HTTP client timeout is at least as large as the effective
        /// query results timeout plus a buffer, so the HTTP layer does not expire before
        /// BigQuery returns. This is called at statement execution time when a
        /// statement-level override may have increased the query results timeout beyond
        /// what was configured at connection open time.
        /// </summary>
        /// <param name="effectiveQueryResultsTimeout">The effective query results timeout for the current statement.</param>
        /// <param name="activity">Optional tracing activity for diagnostic logging.</param>
        internal void EnsureClientTimeoutSufficient(TimeSpan? effectiveQueryResultsTimeout, Activity? activity = null)
        {
            if (Client == null || !effectiveQueryResultsTimeout.HasValue)
                return;

            const int TimeoutBufferSeconds = 30;
            int requiredSeconds = (int)effectiveQueryResultsTimeout.Value.TotalSeconds + TimeoutBufferSeconds;
            TimeSpan requiredTimeout = TimeSpan.FromSeconds(requiredSeconds);

            lock (_clientTimeoutLock)
            {
                BigQueryClient? currentClient = Client;
                if (currentClient == null)
                    return;

                TimeSpan currentTimeout = currentClient.Service.HttpClient.Timeout;
                if (requiredTimeout > currentTimeout)
                {
                    currentClient.Service.HttpClient.Timeout = requiredTimeout;
                    activity?.AddBigQueryTag("client.timeout.adjusted_for_statement_override", true);
                    activity?.AddBigQueryParameterTag(BigQueryParameters.ClientTimeout, requiredSeconds);
                }
            }
        }

        /// <summary>
        /// Initializes the internal BigQuery connection
        /// </summary>
        /// <param name="projectId">A project ID that has been specified by the caller, not a user.</param>
        /// <exception cref="ArgumentException"></exception>
        internal BigQueryClient Open(string? projectId = null)
        {
            return this.TraceActivity(activity =>
            {
                string? billingProjectId = null;
                TimeSpan? clientTimeout = null;

                if (string.IsNullOrEmpty(projectId))
                {
                    // if the caller doesn't specify a projectId, use the default
                    if (!this.properties.TryGetValue(BigQueryParameters.ProjectId, out projectId))
                    {
                        projectId = BigQueryConstants.DetectProjectId;
                    }
                    else
                    {
                        activity?.AddBigQueryParameterTag(BigQueryParameters.ProjectId, projectId);
                    }

                    // in some situations, the publicProjectId gets passed and causes an error when we try to create a query job:
                    //     Google.GoogleApiException : The service bigquery has thrown an exception. HttpStatusCode is Forbidden.
                    //     Access Denied: Project bigquery-public-data: User does not have bigquery.jobs.create permission in
                    //     project bigquery-public-data.
                    // so if that is the case, treat it as if we need to detect the projectId
                    if (projectId.Equals(BigQueryConstants.PublicProjectId, StringComparison.OrdinalIgnoreCase))
                    {
                        projectId = BigQueryConstants.DetectProjectId;
                        activity?.AddBigQueryTag("change_public_projectId_to_detect_project_id", projectId);
                    }
                }

                // the billing project can be null if it's not specified
                billingProjectId = BillingProjectId;
                if (billingProjectId != null)
                {
                    activity?.AddBigQueryParameterTag((BigQueryParameters.BillingProjectId), billingProjectId);
                }

                if (this.properties.TryGetValue(BigQueryParameters.IncludePublicProjectId, out string? result))
                {
                    if (!string.IsNullOrEmpty(result))
                    {
                        if (bool.TryParse(result, out bool includePublic))
                        {
                            this.IncludePublicProjectIds = includePublic;
                            activity?.AddBigQueryParameterTag(BigQueryParameters.IncludePublicProjectId, this.IncludePublicProjectIds);
                        }
                        else
                        {
                            throw new ArgumentException($"The value '{result}' for parameter '{BigQueryParameters.IncludePublicProjectId}' is not a valid boolean.");
                        }
                    }
                }

                // Calculate client timeout using the centralized method
                clientTimeout = CalculateClientTimeout(activity);

                if (this.properties.TryGetValue(BigQueryParameters.CreateLargeResultsDataset, out string? sCreateLargeResultDataset))
                {
                    if (bool.TryParse(sCreateLargeResultDataset, out bool createLargeResultDataset))
                    {
                        CreateLargeResultsDataset = createLargeResultDataset;
                        activity?.AddBigQueryParameterTag(BigQueryParameters.CreateLargeResultsDataset, createLargeResultDataset);
                    }
                    else
                    {
                        throw new ArgumentException($"The value '{sCreateLargeResultDataset}' for parameter '{BigQueryParameters.CreateLargeResultsDataset}' is not a valid boolean.");
                    }
                }

                if (TestRestEndpoint != null)
                {
                    ValidateMockAuthForTestEndpoint(BigQueryParameters.TestRestEndpoint);
                }

                if (TestStorageEndpoint != null)
                {
                    ValidateMockAuthForTestEndpoint(BigQueryParameters.TestStorageEndpoint);
                }

                SetCredential();

                // BillingProjectId (when set) is applied directly to Credential in SetCredential()
                // via CreateWithQuotaProject, so REST, Storage Read, and Storage Write clients all
                // emit x-goog-user-project consistently without conflicting builder/credential
                // QuotaProject settings.
                BigQueryClientBuilder bigQueryClientBuilder = new BigQueryClientBuilder()
                {
                    GoogleCredential = Credential,
                    HttpClientFactory = ProxyManager.CreateHttpClientFactory(_proxyConfiguration),
                    ApplicationName = DriverUserAgent
                };

                bigQueryClientBuilder.ProjectId = !string.IsNullOrEmpty(billingProjectId) ? billingProjectId : projectId;

                if (!string.IsNullOrEmpty(TestRestEndpoint))
                {
                    bigQueryClientBuilder.BaseUri = $"http://{TestRestEndpoint}/bigquery/v2/";
                }
                else if (UniverseDomain != null)
                {
                    // Builds the base URI as https://bigquery.{universe}/ and requires the credential
                    // to belong to the same universe (see SetCredential).
                    bigQueryClientBuilder.UniverseDomain = UniverseDomain;
                    activity?.AddBigQueryParameterTag(BigQueryParameters.UniverseDomain, UniverseDomain);
                }

                if (!string.IsNullOrEmpty(DefaultClientLocation))
                {
                    // If the user selects a public dataset (from a multi-region) but sets this
                    // value to a specific location like us-east4, then there is an error produced
                    // that the caller doesn't have permission to call to the public dataset.
                    // Example:
                    //    Access Denied: Table bigquery-public-data:blockchain_analytics_ethereum_mainnet_us.accounts:
                    //    User does not have permission to query table bigquery-public-data:blockchain_analytics_ethereum_mainnet_us.accounts,
                    //    or perhaps it does not exist.'

                    bigQueryClientBuilder.DefaultLocation = DefaultClientLocation;
                    activity?.AddBigQueryParameterTag(BigQueryParameters.DefaultClientLocation, DefaultClientLocation);
                }
                else
                {
                    activity?.AddBigQueryTag("client.default_location", null);
                }

                BigQueryClient client = bigQueryClientBuilder.Build();

                try
                {
                    if (clientTimeout.HasValue)
                    {
                        client.Service.HttpClient.Timeout = clientTimeout.Value;
                    }
                }
                catch
                {
                    client.Dispose();
                    throw;
                }

                BigQueryClient? previousClient;
                lock (_clientTimeoutLock)
                {
                    previousClient = Client;
                    Client = client;
                }

                if (!ReferenceEquals(previousClient, client))
                {
                    previousClient?.Dispose();
                }

                return client;
            }, ClassName + "." + nameof(Open));
        }

        internal void SetCredential()
        {
            this.TraceActivity(activity =>
            {
                string? clientId = null;
                string? clientSecret = null;
                string? refreshToken = null;
                string? accessToken = null;
                string? audienceUri = null;
                string? authenticationType = null;

                string tokenEndpoint = BigQueryConstants.TokenEndpoint;

                if (!this.properties.TryGetValue(BigQueryParameters.AuthenticationType, out authenticationType))
                {
                    throw new ArgumentException($"The {BigQueryParameters.AuthenticationType} parameter is not present");
                }

                if (this.properties.TryGetValue(BigQueryParameters.AuthenticationType, out string? newAuthenticationType))
                {
                    if (!string.IsNullOrEmpty(newAuthenticationType))
                        authenticationType = newAuthenticationType;

                    if (!authenticationType.Equals(BigQueryConstants.UserAuthenticationType, StringComparison.OrdinalIgnoreCase) &&
                        !authenticationType.Equals(BigQueryConstants.ServiceAccountAuthenticationType, StringComparison.OrdinalIgnoreCase) &&
                        !authenticationType.Equals(BigQueryConstants.EntraIdAuthenticationType, StringComparison.OrdinalIgnoreCase) &&
                        !authenticationType.Equals(BigQueryConstants.MockAuthenticationType, StringComparison.OrdinalIgnoreCase))
                    {
                        throw new ArgumentException($"The {BigQueryParameters.AuthenticationType} parameter can only be `{BigQueryConstants.UserAuthenticationType}`, `{BigQueryConstants.ServiceAccountAuthenticationType}`, `{BigQueryConstants.EntraIdAuthenticationType}` or `{BigQueryConstants.MockAuthenticationType}`");
                    }
                    else
                    {
                        activity?.AddBigQueryParameterTag((BigQueryParameters.AuthenticationType), authenticationType);
                    }
                }

                if (!authenticationType.Equals(BigQueryConstants.EntraIdAuthenticationType, StringComparison.OrdinalIgnoreCase) &&
                    this.properties.TryGetValue(BigQueryParameters.ServiceAccountImpersonationEmail, out string? impersonationEmail) &&
                    !string.IsNullOrEmpty(impersonationEmail))
                {
                    throw new ArgumentException(
                        $"The '{BigQueryParameters.ServiceAccountImpersonationEmail}' parameter is only supported when '{BigQueryParameters.AuthenticationType}' is '{BigQueryConstants.EntraIdAuthenticationType}'.");
                }

                GoogleCredential credential;

                if (!string.IsNullOrEmpty(authenticationType) && authenticationType.Equals(BigQueryConstants.UserAuthenticationType, StringComparison.OrdinalIgnoreCase))
                {
                    if (!string.Equals(EffectiveUniverseDomain, BigQueryConstants.DefaultUniverseDomain, StringComparison.OrdinalIgnoreCase))
                    {
                        throw new ArgumentException(
                            $"The '{BigQueryConstants.UserAuthenticationType}' authentication type is only supported in the default '{BigQueryConstants.DefaultUniverseDomain}' universe domain.");
                    }

                    if (!this.properties.TryGetValue(BigQueryParameters.ClientId, out clientId))
                        throw new ArgumentException($"The {BigQueryParameters.ClientId} parameter is not present");

                    if (!this.properties.TryGetValue(BigQueryParameters.ClientSecret, out clientSecret))
                        throw new ArgumentException($"The {BigQueryParameters.ClientSecret} parameter is not present");

                    if (!this.properties.TryGetValue(BigQueryParameters.RefreshToken, out refreshToken))
                        throw new ArgumentException($"The {BigQueryParameters.RefreshToken} parameter is not present");

                    credential = ApplyScopes(GoogleCredential.FromAccessToken(GetAccessToken(clientId, clientSecret, refreshToken, tokenEndpoint)));
                }
                else if (!string.IsNullOrEmpty(authenticationType) && authenticationType.Equals(BigQueryConstants.EntraIdAuthenticationType, StringComparison.OrdinalIgnoreCase))
                {
                    if (!this.properties.TryGetValue(BigQueryParameters.AccessToken, out accessToken))
                        throw new ArgumentException($"The {BigQueryParameters.AccessToken} parameter is not present");

                    if (!this.properties.TryGetValue(BigQueryParameters.AudienceUri, out audienceUri))
                        throw new ArgumentException($"The {BigQueryParameters.AudienceUri} parameter is not present");

                    credential = ApplyUniverseDomain(ApplyScopes(GoogleCredential.FromAccessToken(
                        ImpersonateIfRequested(TradeEntraIdTokenForBigQueryToken(audienceUri, accessToken, activity), activity))));
                }
                else if (!string.IsNullOrEmpty(authenticationType) && authenticationType.Equals(BigQueryConstants.ServiceAccountAuthenticationType, StringComparison.OrdinalIgnoreCase))
                {
                    string? json = string.Empty;

                    if (!this.properties.TryGetValue(BigQueryParameters.JsonCredential, out json))
                        throw new ArgumentException($"The {BigQueryParameters.JsonCredential} parameter is not present");

                    credential = ApplyScopes(CreateServiceAccountCredential(json));

                    string credentialUniverseDomain = credential.GetUniverseDomain();
                    if (!string.Equals(credentialUniverseDomain, EffectiveUniverseDomain, StringComparison.OrdinalIgnoreCase))
                    {
                        throw new ArgumentException(
                            $"The credential universe domain '{credentialUniverseDomain}' does not match the configured universe domain '{EffectiveUniverseDomain}'.");
                    }
                }
                else if (!string.IsNullOrEmpty(authenticationType) && authenticationType.Equals(BigQueryConstants.MockAuthenticationType, StringComparison.OrdinalIgnoreCase))
                {
                    // Tests can set an access token to observe which credentials a request used.
                    if (!this.properties.TryGetValue(BigQueryParameters.AccessToken, out accessToken) || string.IsNullOrEmpty(accessToken))
                    {
                        accessToken = "mock-token";
                    }
                    credential = ApplyUniverseDomain(ApplyScopes(GoogleCredential.FromAccessToken(accessToken)));
                }
                else
                {
                    throw new ArgumentException($"{authenticationType} is not a valid authenticationType");
                }

                Google.Apis.Http.HttpClientFactory? proxyHttpClientFactory = ProxyManager.CreateHttpClientFactory(_proxyConfiguration);
                if (proxyHttpClientFactory != null)
                {
                    credential = credential.CreateWithHttpClientFactory(proxyHttpClientFactory);
                }

                // When adbc.bigquery.billing_project_id is supplied explicitly, apply it directly
                // to the credential (overriding any quota_project_id embedded in a JSON key) so
                // REST (BigQueryClient), Storage Read (BigQueryReadClient), and Storage Write
                // (BigQueryWriteClient) all emit x-goog-user-project consistently.
                if (BillingProjectId != null)
                {
                    credential = credential.CreateWithQuotaProject(BillingProjectId);
                }

                Credential = credential;
            }, ClassName + "." + nameof(SetCredential));
        }

        /// <summary>
        /// Binds an access-token-based credential (which defaults to googleapis.com) to the
        /// configured universe domain. Service account JSON credentials carry their own
        /// universe_domain and must never be relabeled here.
        /// </summary>
        private GoogleCredential ApplyUniverseDomain(GoogleCredential credential)
        {
            if (UniverseDomain != null &&
                !string.Equals(credential.GetUniverseDomain(), UniverseDomain, StringComparison.OrdinalIgnoreCase))
            {
                return credential.CreateWithUniverseDomain(UniverseDomain);
            }

            return credential;
        }

        private static readonly HashSet<string> s_immutableConnectionOptions = new HashSet<string>(StringComparer.Ordinal)
        {
            BigQueryParameters.AllowLargeResults,
            BigQueryParameters.AllowUnknownUniverseDomain,
            BigQueryParameters.AudienceUri,
            BigQueryParameters.AuthenticationType,
            BigQueryParameters.BillingProjectId,
            BigQueryParameters.CatalogName,
            BigQueryParameters.ClientId,
            BigQueryParameters.ClientSecret,
            BigQueryParameters.ClientTimeout,
            BigQueryParameters.CreateLargeResultsDataset,
            BigQueryParameters.CustomUserAgent,
            BigQueryParameters.DefaultClientLocation,
            BigQueryParameters.EvaluationKind,
            BigQueryParameters.GetQueryResultsOptionsTimeout,
            BigQueryParameters.IncludeConstraintsWithGetObjects,
            BigQueryParameters.IncludePublicProjectId,
            BigQueryParameters.IngestFormat,
            BigQueryParameters.IngestGrpcCompression,
            BigQueryParameters.IngestMaxInFlightBatches,
            BigQueryParameters.IsMetadataCommand,
            BigQueryParameters.JsonCredential,
            BigQueryParameters.LargeDecimalsAsString,
            BigQueryParameters.LargeResultsDataset,
            BigQueryParameters.LargeResultsDestinationTable,
            BigQueryParameters.MaxFetchConcurrency,
            BigQueryParameters.MaximumRetryAttempts,
            BigQueryParameters.ProjectId,
            BigQueryParameters.ProxyHost,
            BigQueryParameters.ProxyPassword,
            BigQueryParameters.ProxyPort,
            BigQueryParameters.ProxyProtocol,
            BigQueryParameters.ProxyUser,
            BigQueryParameters.RefreshToken,
            BigQueryParameters.RetryDelayMs,
            BigQueryParameters.SchemaName,
            BigQueryParameters.Scopes,
            BigQueryParameters.ServiceAccountImpersonationEmail,
            BigQueryParameters.StatementIndex,
            BigQueryParameters.StatementType,
            BigQueryParameters.TableName,
            BigQueryParameters.TestRestEndpoint,
            BigQueryParameters.TestStorageEndpoint,
            BigQueryParameters.UniverseDomain,
            BigQueryParameters.UseJobCreationMode,
            BigQueryParameters.UseLastStatement,
            BigQueryParameters.UseLegacySQL,
            ListenersOptions.Exporter,
            ListenersOptions.AdbcFile.Location,
            ListenersOptions.AdbcFile.MaxTraceFileSizeKb,
            ListenersOptions.AdbcFile.MaxTraceFiles,
        };

        public override void SetOption(string key, string value)
        {
            if (key == null)
            {
                throw new ArgumentNullException(nameof(key));
            }

            this.TraceActivity(activity =>
            {
                switch (key)
                {
                    case BigQueryParameters.AccessToken:
                        if (!this.properties.TryGetValue(BigQueryParameters.AuthenticationType, out string? authType) ||
                            (!authType.Equals(BigQueryConstants.EntraIdAuthenticationType, StringComparison.OrdinalIgnoreCase) &&
                             !authType.Equals(BigQueryConstants.MockAuthenticationType, StringComparison.OrdinalIgnoreCase)))
                        {
                            throw new AdbcException(
                                $"Option '{key}' is only supported for '{BigQueryConstants.EntraIdAuthenticationType}' authentication.",
                                AdbcStatusCode.InvalidState);
                        }

                        // Don't log the access token value, but do log that it was set
                        activity?.AddTag(key + ".set", "***");
                        bool hadPreviousToken = this.properties.TryGetValue(key, out string? previousToken);
                        this.properties[key] = value;
                        try
                        {
                            UpdateClientToken();
                        }
                        catch
                        {
                            if (hadPreviousToken)
                            {
                                this.properties[key] = previousToken!;
                            }
                            else
                            {
                                this.properties.Remove(key);
                            }
                            throw;
                        }
                        break;
                    case AdbcOptions.Telemetry.TraceParent:
                        activity?.AddTag(key + ".set", value);
                        this.properties[key] = value;
                        SetTraceParent(string.IsNullOrWhiteSpace(value) ? null : value);
                        break;
                    case AdbcOptions.Connection.Autocommit:
                        bool autoCommit;
                        try
                        {
                            autoCommit = AdbcOptions.GetEnabled(value);
                        }
                        catch (NotSupportedException ex)
                        {
                            throw new AdbcException(
                                $"Unsupported value '{value}' for option '{key}'.",
                                AdbcStatusCode.InvalidArgument,
                                ex);
                        }
                        activity?.AddTag(key + ".set", autoCommit);
                        AutoCommit = autoCommit;
                        break;
                    default:
                        if (s_immutableConnectionOptions.Contains(key))
                        {
                            throw new AdbcException(
                                $"Option '{key}' cannot be set after the connection is created. Pass it to {nameof(BigQueryDriver)}.{nameof(BigQueryDriver.Open)} or {nameof(BigQueryDatabase)}.{nameof(BigQueryDatabase.Connect)}.",
                                AdbcStatusCode.InvalidState);
                        }
                        throw AdbcException.NotImplemented(
                            $"Option '{key}' is not supported by {nameof(BigQueryConnection)}.{nameof(SetOption)}.");
                }
            }, ClassName + "." + nameof(SetOption));
        }

        /// <summary>
        /// Parses and validates a service account JSON credential before constructing a
        /// <see cref="GoogleCredential"/>. Only <c>service_account</c> credentials are accepted,
        /// preventing <c>external_account</c> or other credential types from accessing local files
        /// or internal metadata endpoints.
        /// </summary>
        private GoogleCredential CreateServiceAccountCredential(string? json)
        {
            if (string.IsNullOrWhiteSpace(json))
            {
                throw new ArgumentException($"The {BigQueryParameters.JsonCredential} parameter cannot be null or empty.");
            }

            JsonCredentialParameters? parameters;
            try
            {
                parameters = NewtonsoftJsonSerializer.Instance.Deserialize<JsonCredentialParameters>(json);
            }
            catch (Exception ex)
            {
                throw new ArgumentException($"The {BigQueryParameters.JsonCredential} parameter is not valid JSON.", ex);
            }

            if (parameters == null)
            {
                throw new ArgumentException($"The {BigQueryParameters.JsonCredential} parameter is not valid JSON.");
            }

            if (!string.Equals(parameters.Type, JsonCredentialParameters.ServiceAccountCredentialType, StringComparison.Ordinal))
            {
                throw new ArgumentException(
                    $"Unsupported credential type in '{BigQueryParameters.JsonCredential}'. Only '{JsonCredentialParameters.ServiceAccountCredentialType}' credentials are supported for '{BigQueryConstants.ServiceAccountAuthenticationType}' authentication.");
            }

            ValidateServiceAccountTokenUri(parameters.TokenUri, EffectiveUniverseDomain, AllowUnknownUniverseDomain);

            return CredentialFactory.FromJsonParameters<ServiceAccountCredential>(parameters).ToGoogleCredential();
        }

        internal static void ValidateServiceAccountTokenUri(
            string? tokenUri,
            string effectiveUniverseDomain,
            bool allowUnknownUniverseDomain)
        {
            if (tokenUri == null || tokenUri.Length == 0)
            {
                return;
            }

            if (string.IsNullOrWhiteSpace(tokenUri) ||
                !Uri.TryCreate(tokenUri, UriKind.Absolute, out Uri? uri) ||
                !string.Equals(uri.Scheme, Uri.UriSchemeHttps, StringComparison.OrdinalIgnoreCase) ||
                !string.IsNullOrEmpty(uri.UserInfo) ||
                !string.IsNullOrEmpty(uri.Query) ||
                !string.IsNullOrEmpty(uri.Fragment))
            {
                throw new ArgumentException(
                    $"The 'token_uri' in '{BigQueryParameters.JsonCredential}' must be a valid HTTPS URL.");
            }

            if (allowUnknownUniverseDomain)
            {
                return;
            }

            if (!uri.IsDefaultPort)
            {
                throw new ArgumentException(
                    $"The 'token_uri' in '{BigQueryParameters.JsonCredential}' is not an expected Google OAuth2 token endpoint for universe domain '{effectiveUniverseDomain}'.");
            }

            string expectedOAuthHost = $"oauth2.{effectiveUniverseDomain}";
            bool isExpectedUniverseTokenEndpoint =
                string.Equals(uri.Host, expectedOAuthHost, StringComparison.OrdinalIgnoreCase) &&
                string.Equals(uri.AbsolutePath, "/token", StringComparison.Ordinal);

            bool isDefaultLegacyTokenEndpoint =
                string.Equals(effectiveUniverseDomain, BigQueryConstants.DefaultUniverseDomain, StringComparison.OrdinalIgnoreCase) &&
                Uri.TryCreate(BigQueryConstants.TokenEndpoint, UriKind.Absolute, out Uri? legacyUri) &&
                string.Equals(uri.Host, legacyUri.Host, StringComparison.OrdinalIgnoreCase) &&
                string.Equals(uri.AbsolutePath, legacyUri.AbsolutePath, StringComparison.Ordinal);

            if (!isExpectedUniverseTokenEndpoint && !isDefaultLegacyTokenEndpoint)
            {
                throw new ArgumentException(
                    $"The 'token_uri' in '{BigQueryParameters.JsonCredential}' is not an expected Google OAuth2 token endpoint for universe domain '{effectiveUniverseDomain}'.");
            }
        }

        /// <summary>
        /// Apply any additional scopes to the credential.
        /// </summary>
        /// <param name="credential"><see cref="GoogleCredential"/></param>
        /// <returns></returns>
        private GoogleCredential ApplyScopes(GoogleCredential credential)
        {
            if (credential == null) throw new ArgumentNullException(nameof(credential));

            if (this.properties.TryGetValue(BigQueryParameters.Scopes, out string? scopes))
            {
                if (!string.IsNullOrEmpty(scopes))
                {
                    IEnumerable<string> parsedScopes = scopes.Split(',').Where(x => x.Length > 0);

                    return credential.CreateScoped(parsedScopes);
                }
            }

            return credential;
        }

        /// <summary>
        /// Applies service account impersonation to an already-federated token when the caller asked
        /// for it, so BigQuery grants can live on a shared service account rather than each user.
        /// </summary>
        internal string? ImpersonateIfRequested(string? federatedToken, Activity? activity)
        {
            this.properties.TryGetValue(BigQueryParameters.ServiceAccountImpersonationEmail, out string? impersonationEmail);

            // Deliberately IsNullOrEmpty: a whitespace value must reach validation, not opt out.
            if (string.IsNullOrEmpty(impersonationEmail) || string.IsNullOrEmpty(federatedToken))
            {
                return federatedToken;
            }

            this.properties.TryGetValue(BigQueryParameters.Scopes, out string? scopes);

            // generateAccessToken takes one array element per scope; joining them would be sent as
            // a single malformed scope.
            string[] scopeList = string.IsNullOrWhiteSpace(scopes)
                ? new[] { BigQueryConstants.EntraIdScope }
                : scopes!.Split(',').Select(x => x.Trim()).Where(x => x.Length > 0).ToArray();

            return WorkloadIdentityFederation.ImpersonateServiceAccount(
                this.httpClient, impersonationEmail!, scopeList, federatedToken!, activity);
        }

        public override IArrowArrayStream GetInfo(IReadOnlyList<AdbcInfoCode> codes)
        {
            return this.TraceActivity(activity =>
            {
                const int strValTypeID = 0;

                UnionType infoUnionType = new UnionType(
                    new Field[]
                    {
                    new Field("string_value", StringType.Default, true),
                    new Field("bool_value", BooleanType.Default, true),
                    new Field("int64_value", Int64Type.Default, true),
                    new Field("int32_bitmask", Int32Type.Default, true),
                    new Field(
                        "string_list",
                        new ListType(
                            new Field("item", StringType.Default, true)
                        ),
                        false
                    ),
                    new Field(
                        "int32_to_int32_list_map",
                        new ListType(
                            new Field("entries", new StructType(
                                new Field[]
                                {
                                    new Field("key", Int32Type.Default, false),
                                    new Field("value", Int32Type.Default, true),
                                }
                                ), false)
                        ),
                        true
                    )
                    },
                    new int[] { 0, 1, 2, 3, 4, 5 }.ToArray(),
                    UnionMode.Dense);

                if (codes.Count == 0)
                {
                    codes = infoSupportedCodes;
                }

                UInt32Array.Builder infoNameBuilder = new UInt32Array.Builder();
                ArrowBuffer.Builder<byte> typeBuilder = new ArrowBuffer.Builder<byte>();
                ArrowBuffer.Builder<int> offsetBuilder = new ArrowBuffer.Builder<int>();
                StringArray.Builder stringInfoBuilder = new StringArray.Builder();
                int nullCount = 0;
                int arrayLength = codes.Count;

                foreach (AdbcInfoCode code in codes)
                {
                    string tagKey = SemanticConventions.Db.Operation.Parameter(code.ToString().ToLowerInvariant());
                    string? tagValue = null;
                    switch (code)
                    {
                        case AdbcInfoCode.DriverName:
                            infoNameBuilder.Append((UInt32)code);
                            typeBuilder.Append(strValTypeID);
                            offsetBuilder.Append(stringInfoBuilder.Length);
                            stringInfoBuilder.Append(infoDriverName);
                            tagValue = infoDriverName;
                            break;
                        case AdbcInfoCode.DriverVersion:
                            infoNameBuilder.Append((UInt32)code);
                            typeBuilder.Append(strValTypeID);
                            offsetBuilder.Append(stringInfoBuilder.Length);
                            stringInfoBuilder.Append(BigQueryUtils.BigQueryAssemblyVersion);
                            tagValue = BigQueryUtils.BigQueryAssemblyVersion;
                            break;
                        case AdbcInfoCode.DriverArrowVersion:
                            infoNameBuilder.Append((UInt32)code);
                            typeBuilder.Append(strValTypeID);
                            offsetBuilder.Append(stringInfoBuilder.Length);
                            stringInfoBuilder.Append(infoDriverArrowVersion);
                            tagValue = infoDriverArrowVersion;
                            break;
                        case AdbcInfoCode.VendorName:
                            infoNameBuilder.Append((UInt32)code);
                            typeBuilder.Append(strValTypeID);
                            offsetBuilder.Append(stringInfoBuilder.Length);
                            stringInfoBuilder.Append(infoVendorName);
                            tagValue = infoVendorName;
                            break;
                        default:
                            infoNameBuilder.Append((UInt32)code);
                            typeBuilder.Append(strValTypeID);
                            offsetBuilder.Append(stringInfoBuilder.Length);
                            stringInfoBuilder.AppendNull();
                            nullCount++;
                            break;
                    }
                    activity?.AddTag(tagKey, tagValue);
                }

                StructType entryType = new StructType(
                    new Field[] {
                    new Field("key", Int32Type.Default, false),
                    new Field("value", Int32Type.Default, true)});

                StructArray entriesDataArray = new StructArray(entryType, 0,
                    new[] { new Int32Array.Builder().Build(), new Int32Array.Builder().Build() },
                    new ArrowBuffer.BitmapBuilder().Build());

                IArrowArray[] childrenArrays = new IArrowArray[]
                {
                stringInfoBuilder.Build(),
                new BooleanArray.Builder().Build(),
                new Int64Array.Builder().Build(),
                new Int32Array.Builder().Build(),
                new ListArray.Builder(StringType.Default).Build(),
                new List<IArrowArray?>(){ entriesDataArray }.BuildListArrayForType(entryType)
                };

                DenseUnionArray infoValue = new DenseUnionArray(infoUnionType, arrayLength, childrenArrays, typeBuilder.Build(), offsetBuilder.Build(), nullCount);

                IArrowArray[] dataArrays = new IArrowArray[]
                {
                infoNameBuilder.Build(),
                infoValue
                };
                StandardSchemas.GetInfoSchema.Validate(dataArrays);

                return new BigQueryInfoArrowStream(StandardSchemas.GetInfoSchema, dataArrays);
            }, ClassName + "." + nameof(GetInfo));
        }

        public override IArrowArrayStream GetObjects(
            GetObjectsDepth depth,
            string? catalogPattern,
            string? dbSchemaPattern,
            string? tableNamePattern,
            IReadOnlyList<string>? tableTypes,
            string? columnNamePattern)
        {
            return this.TraceActivity(activity =>
            {
                try
                {
                    IArrowArray[] dataArrays = GetCatalogs(depth, catalogPattern, dbSchemaPattern,
                        tableNamePattern, tableTypes, columnNamePattern);

                    return new BigQueryInfoArrowStream(StandardSchemas.GetObjectsSchema, dataArrays);
                }
                catch (Exception ex) when (IsUnauthorizedException(ex, out GoogleApiException? googleEx))
                {
                    throw new AdbcException(googleEx!.Message, AdbcStatusCode.Unauthorized, ex);
                }
            }, ClassName + "." + nameof(GetObjects));
        }

        /// <summary>
        /// Renews the internal BigQueryClient with updated credentials.
        /// </summary>
        internal void UpdateClientToken()
        {
            // there isn't a way to set the credentials, just need to open a new client
            Open();
        }

        /// <summary>
        /// Determines if the token needs to be updated.
        /// </summary>
        public bool TokenRequiresUpdate(Exception ex) => BigQueryUtils.TokenRequiresUpdate(ex);

        private async Task<T> ExecuteWithRetriesAsync<T>(Func<Task<T>> action, Activity? activity) => await RetryManager.ExecuteWithRetriesAsync<T>(this, action, activity, MaxRetryAttempts, RetryDelayMs);

        /// <summary>
        /// Executes the query using the BigQueryClient.
        /// </summary>
        /// <param name="sql">The query to execute.</param>
        /// <param name="parameters">Parameters to include.</param>
        /// <param name="queryOptions">Additional query options.</param>
        /// <param name="resultsOptions">Additional result options.</param>
        /// <returns></returns>
        /// <remarks>
        /// Can later add logging or metrics around query calls.
        /// </remarks>
        private BigQueryResults? ExecuteQuery(string sql, IEnumerable<BigQueryParameter>? parameters, QueryOptions? queryOptions = null, GetQueryResultsOptions? resultsOptions = null)
        {
            if (Client == null) { Client = Open(); }

            return this.TraceActivity(activity =>
            {
                try
                {
                    activity?.AddConditionalTag(SemanticConventions.Db.Query.Text, sql, IsSafeToTrace);
                    Task<BigQueryResults> func()
                    {
                        return this.TraceActivityAsync(async (activity) =>
                        {
                            BigQueryJob job = await Client.CreateQueryJobAsync(sql, parameters ?? Enumerable.Empty<BigQueryParameter>(), queryOptions);
                            activity?.AddBigQueryTag("job_id", job.Reference.JobId);
                            return await job.GetQueryResultsAsync(resultsOptions);
                        }, ClassName + "." + nameof(ExecuteQuery) + "." + nameof(BigQueryJob.GetQueryResultsAsync));
                    }
                    BigQueryResults? result = ExecuteWithRetriesAsync(func, activity).GetAwaiter().GetResult();

                    return result;
                }
                catch (Exception ex) when (IsUnauthorizedException(ex, out GoogleApiException? googleEx))
                {
                    throw new AdbcException(googleEx!.Message, AdbcStatusCode.Unauthorized, ex);
                }
            }, ClassName + "." + nameof(ExecuteQuery));
        }

        internal static bool IsUnauthorizedException(Exception ex, out GoogleApiException? googleEx)
        {
            return BigQueryUtils.ContainsException(ex, out googleEx) &&
                   (googleEx!.Error?.Code == (int)System.Net.HttpStatusCode.Unauthorized ||
                    googleEx.HttpStatusCode == System.Net.HttpStatusCode.Unauthorized);
        }

        /// <summary>
        /// Executes a SQL command within the context of the active session (if any).
        /// Used internally for transaction management (BEGIN/COMMIT/ROLLBACK) and session lifecycle.
        /// </summary>
        /// <param name="sql">The SQL statement to execute.</param>
        /// <param name="createSession">If true, requests BigQuery to create a new session.</param>
        /// <returns>The BigQueryJob for the executed command.</returns>
        private BigQueryJob ExecuteSessionCommand(string sql, bool createSession = false)
        {
            if (Client == null) { Client = Open(); }

            return this.TraceActivity(activity =>
            {
                activity?.AddConditionalTag(SemanticConventions.Db.Query.Text, sql, IsSafeToTrace);
                if (_sessionId != null)
                {
                    activity?.AddBigQueryTag("session_id", _sessionId);
                }
                if (createSession)
                {
                    activity?.AddBigQueryTag("create_session", true);
                }

                QueryOptions queryOptions = new QueryOptions
                {
                    ConfigurationModifier = query =>
                    {
                        if (createSession)
                        {
                            query.CreateSession = true;
                        }
                        if (_sessionId != null)
                        {
                            query.ConnectionProperties ??= new List<ConnectionProperty>();
                            query.ConnectionProperties.Add(new ConnectionProperty
                            {
                                Key = "session_id",
                                Value = _sessionId,
                            });
                        }
                    }
                };

                Task<BigQueryJob> func()
                {
                    return Client.CreateQueryJobAsync(sql, System.Array.Empty<BigQueryParameter>(), queryOptions);
                }

                BigQueryJob job = ExecuteWithRetriesAsync<BigQueryJob>(func, activity).GetAwaiter().GetResult();
                activity?.AddBigQueryTag("job_id", job.Reference.JobId);
                job.GetQueryResultsAsync().GetAwaiter().GetResult();
                return job;
            }, ClassName + "." + nameof(ExecuteSessionCommand));
        }

        private IArrowArray[] GetCatalogs(
            GetObjectsDepth depth,
            string? catalogPattern,
            string? dbSchemaPattern,
            string? tableNamePattern,
            IReadOnlyList<string>? tableTypes,
            string? columnNamePattern)
        {
            return this.TraceActivity(activity =>
            {
                StringArray.Builder catalogNameBuilder = new StringArray.Builder();
                List<IArrowArray?> catalogDbSchemasValues = new List<IArrowArray?>();
                Regex? catalogRegex = CreateSearchPatternRegex(catalogPattern);
                Regex? dbSchemaRegex = depth == GetObjectsDepth.Catalogs ? null : CreateSearchPatternRegex(dbSchemaPattern);
                PagedEnumerable<ProjectList, CloudProject>? catalogs;
                List<string> projectIds = new List<string>();

                Func<Task<PagedEnumerable<ProjectList, CloudProject>?>> func = () => Task.Run(() =>
                {
                    // stick with this call because PagedAsyncEnumerable has different behaviors for selecting items
                    return Client?.ListProjects();
                });

                catalogs = ExecuteWithRetriesAsync<PagedEnumerable<ProjectList, CloudProject>?>(func, activity).GetAwaiter().GetResult();

                if (catalogs != null)
                {
                    projectIds = catalogs.Select(x => x.ProjectId).ToList();
                }

                if (this.IncludePublicProjectIds && !projectIds.Contains(BigQueryConstants.PublicProjectId))
                    projectIds.Add(BigQueryConstants.PublicProjectId);

                projectIds.Sort();

                foreach (string projectId in projectIds)
                {
                    if (IsSearchPatternMatch(catalogRegex, projectId))
                    {
                        catalogNameBuilder.Append(projectId);

                        if (depth == GetObjectsDepth.Catalogs)
                        {
                            catalogDbSchemasValues.Add(null);
                        }
                        else
                        {
                            catalogDbSchemasValues.Add(GetDbSchemas(
                                depth, projectId, dbSchemaRegex,
                                tableNamePattern, tableTypes, columnNamePattern));
                        }
                    }
                }

                IArrowArray[] dataArrays = new IArrowArray[]
                {
                catalogNameBuilder.Build(),
                catalogDbSchemasValues.BuildListArrayForType(new StructType(StandardSchemas.DbSchemaSchema)),
                };

                StandardSchemas.GetObjectsSchema.Validate(dataArrays);

                return dataArrays;
            }, ClassName + "." + nameof(GetCatalogs));
        }

        private StructArray GetDbSchemas(
            GetObjectsDepth depth,
            string catalog,
            Regex? dbSchemaRegex,
            string? tableNamePattern,
            IReadOnlyList<string>? tableTypes,
            string? columnNamePattern)
        {
            return this.TraceActivity(activity =>
            {
                StringArray.Builder dbSchemaNameBuilder = new StringArray.Builder();
                List<IArrowArray?> dbSchemaTablesValues = new List<IArrowArray?>();
                ArrowBuffer.BitmapBuilder nullBitmapBuffer = new ArrowBuffer.BitmapBuilder();
                int length = 0;

                Func<Task<PagedEnumerable<DatasetList, BigQueryDataset>?>> func = () => Task.Run(() =>
                {
                    // stick with this call because PagedAsyncEnumerable has different behaviors for selecting items
                    return Client?.ListDatasets(catalog);
                });

                PagedEnumerable<DatasetList, BigQueryDataset>? schemas = ExecuteWithRetriesAsync<PagedEnumerable<DatasetList, BigQueryDataset>?>(func, activity).GetAwaiter().GetResult();

                if (schemas != null)
                {
                    foreach (BigQueryDataset schema in schemas)
                    {
                        if (IsSearchPatternMatch(dbSchemaRegex, schema.Reference.DatasetId))
                        {
                            dbSchemaNameBuilder.Append(schema.Reference.DatasetId);
                            length++;
                            nullBitmapBuffer.Append(true);

                            if (depth == GetObjectsDepth.DbSchemas)
                            {
                                dbSchemaTablesValues.Add(null);
                            }
                            else
                            {
                                dbSchemaTablesValues.Add(GetTableSchemas(
                                    depth, catalog, schema.Reference.DatasetId,
                                    tableNamePattern, tableTypes, columnNamePattern));
                            }
                        }
                    }
                }

                IArrowArray[] dataArrays = new IArrowArray[]
                {
                    dbSchemaNameBuilder.Build(),
                    dbSchemaTablesValues.BuildListArrayForType(new StructType(StandardSchemas.TableSchema)),
                };
                StandardSchemas.DbSchemaSchema.Validate(dataArrays);

                return new StructArray(
                    new StructType(StandardSchemas.DbSchemaSchema),
                    length,
                    dataArrays,
                    nullBitmapBuffer.Build());
            }, ClassName + "." + nameof(GetDbSchemas));
        }

        private StructArray GetTableSchemas(
            GetObjectsDepth depth,
            string catalog,
            string dbSchema,
            string? tableNamePattern,
            IReadOnlyList<string>? tableTypes,
            string? columnNamePattern)
        {
            return this.TraceActivity(activity =>
            {
                StringArray.Builder tableNameBuilder = new StringArray.Builder();
                StringArray.Builder tableTypeBuilder = new StringArray.Builder();
                List<IArrowArray?> tableColumnsValues = new List<IArrowArray?>();
                List<IArrowArray?> tableConstraintsValues = new List<IArrowArray?>();
                ArrowBuffer.BitmapBuilder nullBitmapBuffer = new ArrowBuffer.BitmapBuilder();
                int length = 0;

                string query = string.Format("SELECT * FROM `{0}`.`{1}`.INFORMATION_SCHEMA.TABLES",
                    SanitizeIdentifier(catalog), SanitizeIdentifier(dbSchema));

                List<BigQueryParameter> parameters = new List<BigQueryParameter>();
                List<string> predicates = new List<string>();

                if (tableNamePattern != null)
                {
                    predicates.Add("table_name LIKE @tableNamePattern");
                    parameters.Add(new BigQueryParameter("tableNamePattern", BigQueryDbType.String, EscapeLikePattern(tableNamePattern)));
                }

                if (tableTypes?.Count > 0)
                {
                    // IN UNNEST rather than IN, because BigQuery does not expand a single array
                    // parameter into an IN list.
                    predicates.Add("table_type IN UNNEST(@tableTypes)");
                    parameters.Add(new BigQueryParameter("tableTypes", BigQueryDbType.Array, tableTypes.Select(x => x.ToUpperInvariant()).ToList())
                    {
                        ArrayElementType = BigQueryDbType.String,
                    });
                }

                if (predicates.Count > 0)
                {
                    query = string.Concat(query, " WHERE ", string.Join(" AND ", predicates));
                }

                BigQueryResults? result = ExecuteQuery(query, parameters);

                if (result != null)
                {
                    bool includeConstraints = true;

                    if (this.properties.TryGetValue(BigQueryParameters.IncludeConstraintsWithGetObjects, out string? includeConstraintsValue))
                    {
                        bool.TryParse(includeConstraintsValue, out includeConstraints);
                    }

                    foreach (BigQueryRow row in result)
                    {
                        tableNameBuilder.Append(GetValue(row["table_name"]));
                        tableTypeBuilder.Append(GetValue(row["table_type"]));
                        nullBitmapBuffer.Append(true);
                        length++;

                        if (depth == GetObjectsDepth.All && includeConstraints)
                        {
                            tableConstraintsValues.Add(GetConstraintSchema(
                                depth, catalog, dbSchema, GetValue(row["table_name"]), columnNamePattern));
                        }
                        else
                        {
                            tableConstraintsValues.Add(null);
                        }

                        if (depth == GetObjectsDepth.Tables)
                        {
                            tableColumnsValues.Add(null);
                        }
                        else
                        {
                            tableColumnsValues.Add(GetColumnSchema(catalog, dbSchema, GetValue(row["table_name"]), columnNamePattern));
                        }
                    }
                }

                IArrowArray[] dataArrays = new IArrowArray[]
                {
                    tableNameBuilder.Build(),
                    tableTypeBuilder.Build(),
                    tableColumnsValues.BuildListArrayForType(new StructType(StandardSchemas.ColumnSchema)),
                    tableConstraintsValues.BuildListArrayForType(new StructType(StandardSchemas.ConstraintSchema))
                };
                StandardSchemas.TableSchema.Validate(dataArrays);

                return new StructArray(
                    new StructType(StandardSchemas.TableSchema),
                    length,
                    dataArrays,
                    nullBitmapBuffer.Build());
            }, ClassName + "." + nameof(GetTableSchemas));
        }

        private StructArray GetColumnSchema(
            string catalog,
            string dbSchema,
            string table,
            string? columnNamePattern)
        {
            return this.TraceActivity(activity =>
            {
                StringArray.Builder columnNameBuilder = new StringArray.Builder();
                Int32Array.Builder ordinalPositionBuilder = new Int32Array.Builder();
                StringArray.Builder remarksBuilder = new StringArray.Builder();
                Int16Array.Builder xdbcDataTypeBuilder = new Int16Array.Builder();
                StringArray.Builder xdbcTypeNameBuilder = new StringArray.Builder();
                Int32Array.Builder xdbcColumnSizeBuilder = new Int32Array.Builder();
                Int16Array.Builder xdbcDecimalDigitsBuilder = new Int16Array.Builder();
                Int16Array.Builder xdbcNumPrecRadixBuilder = new Int16Array.Builder();
                Int16Array.Builder xdbcNullableBuilder = new Int16Array.Builder();
                StringArray.Builder xdbcColumnDefBuilder = new StringArray.Builder();
                Int16Array.Builder xdbcSqlDataTypeBuilder = new Int16Array.Builder();
                Int16Array.Builder xdbcDatetimeSubBuilder = new Int16Array.Builder();
                Int32Array.Builder xdbcCharOctetLengthBuilder = new Int32Array.Builder();
                StringArray.Builder xdbcIsNullableBuilder = new StringArray.Builder();
                StringArray.Builder xdbcScopeCatalogBuilder = new StringArray.Builder();
                StringArray.Builder xdbcScopeSchemaBuilder = new StringArray.Builder();
                StringArray.Builder xdbcScopeTableBuilder = new StringArray.Builder();
                BooleanArray.Builder xdbcIsAutoincrementBuilder = new BooleanArray.Builder();
                BooleanArray.Builder xdbcIsGeneratedcolumnBuilder = new BooleanArray.Builder();
                ArrowBuffer.BitmapBuilder nullBitmapBuffer = new ArrowBuffer.BitmapBuilder();
                int length = 0;

                string query = string.Format("SELECT * FROM `{0}`.`{1}`.INFORMATION_SCHEMA.COLUMNS WHERE table_name = @tableName",
                    SanitizeIdentifier(catalog), SanitizeIdentifier(dbSchema));

                List<BigQueryParameter> parameters = new List<BigQueryParameter>
                {
                    new BigQueryParameter("tableName", BigQueryDbType.String, table),
                };

                if (columnNamePattern != null)
                {
                    query = string.Concat(query, " AND column_name LIKE @columnNamePattern");
                    parameters.Add(new BigQueryParameter("columnNamePattern", BigQueryDbType.String, EscapeLikePattern(columnNamePattern)));
                }

                BigQueryResults? result = ExecuteQuery(query, parameters);

                if (result != null)
                {
                    foreach (BigQueryRow row in result)
                    {
                        columnNameBuilder.Append(GetValue(row["column_name"]));
                        ordinalPositionBuilder.Append((int)(long)row["ordinal_position"]);
                        remarksBuilder.Append("");

                        string dataType = ToTypeName(GetValue(row["data_type"]), out string suffix);

                        if ((dataType.StartsWith("NUMERIC") ||
                             dataType.StartsWith("DECIMAL") ||
                             dataType.StartsWith("BIGNUMERIC") ||
                             dataType.StartsWith("BIGDECIMAL"))
                            && !string.IsNullOrEmpty(suffix))
                        {
                            ParsedDecimalValues values = ParsePrecisionAndScale(suffix);
                            xdbcColumnSizeBuilder.Append(values.Precision);
                            xdbcDecimalDigitsBuilder.Append(Convert.ToInt16(values.Scale));
                        }
                        else
                        {
                            xdbcColumnSizeBuilder.AppendNull();
                            xdbcDecimalDigitsBuilder.AppendNull();
                        }

                        xdbcDataTypeBuilder.AppendNull();
                        xdbcTypeNameBuilder.Append(dataType);
                        xdbcNumPrecRadixBuilder.AppendNull();
                        xdbcNullableBuilder.AppendNull();
                        xdbcColumnDefBuilder.AppendNull();
                        xdbcSqlDataTypeBuilder.Append((short)ToXdbcDataType(dataType));
                        xdbcDatetimeSubBuilder.AppendNull();
                        xdbcCharOctetLengthBuilder.AppendNull();
                        xdbcIsNullableBuilder.Append(row["is_nullable"].ToString());
                        xdbcScopeCatalogBuilder.AppendNull();
                        xdbcScopeSchemaBuilder.AppendNull();
                        xdbcScopeTableBuilder.AppendNull();
                        xdbcIsAutoincrementBuilder.AppendNull();
                        xdbcIsGeneratedcolumnBuilder.Append(GetValue(row["is_generated"]).ToUpper() == "YES");
                        nullBitmapBuffer.Append(true);
                        length++;
                    }
                }
                IArrowArray[] dataArrays = new IArrowArray[]
                {
                    columnNameBuilder.Build(),
                    ordinalPositionBuilder.Build(),
                    remarksBuilder.Build(),
                    xdbcDataTypeBuilder.Build(),
                    xdbcTypeNameBuilder.Build(),
                    xdbcColumnSizeBuilder.Build(),
                    xdbcDecimalDigitsBuilder.Build(),
                    xdbcNumPrecRadixBuilder.Build(),
                    xdbcNullableBuilder.Build(),
                    xdbcColumnDefBuilder.Build(),
                    xdbcSqlDataTypeBuilder.Build(),
                    xdbcDatetimeSubBuilder.Build(),
                    xdbcCharOctetLengthBuilder.Build(),
                    xdbcIsNullableBuilder.Build(),
                    xdbcScopeCatalogBuilder.Build(),
                    xdbcScopeSchemaBuilder.Build(),
                    xdbcScopeTableBuilder.Build(),
                    xdbcIsAutoincrementBuilder.Build(),
                    xdbcIsGeneratedcolumnBuilder.Build()
                };
                StandardSchemas.ColumnSchema.Validate(dataArrays);

                return new StructArray(
                    new StructType(StandardSchemas.ColumnSchema),
                    length,
                    dataArrays,
                    nullBitmapBuffer.Build());
            }, ClassName + "." + nameof(GetColumnSchema));
        }

        private StructArray GetConstraintSchema(
            GetObjectsDepth depth,
            string catalog,
            string dbSchema,
            string table,
            string? columnNamePattern)
        {
            return this.TraceActivity(activity =>
            {
                StringArray.Builder constraintNameBuilder = new StringArray.Builder();
                StringArray.Builder constraintTypeBuilder = new StringArray.Builder();
                List<IArrowArray?> constraintColumnNamesValues = new List<IArrowArray?>();
                List<IArrowArray?> constraintColumnUsageValues = new List<IArrowArray?>();
                ArrowBuffer.BitmapBuilder nullBitmapBuffer = new ArrowBuffer.BitmapBuilder();
                int length = 0;

                string query = string.Format("SELECT * FROM `{0}`.`{1}`.INFORMATION_SCHEMA.TABLE_CONSTRAINTS WHERE table_name = @tableName",
                   SanitizeIdentifier(catalog), SanitizeIdentifier(dbSchema));

                BigQueryResults? result = ExecuteQuery(query, new List<BigQueryParameter>
                {
                    new BigQueryParameter("tableName", BigQueryDbType.String, table),
                });

                if (result != null)
                {
                    foreach (BigQueryRow row in result)
                    {
                        string constraintName = GetValue(row["constraint_name"]);
                        constraintNameBuilder.Append(constraintName);
                        string constraintType = GetValue(row["constraint_type"]);
                        constraintTypeBuilder.Append(constraintType);
                        nullBitmapBuffer.Append(true);
                        length++;

                        if (depth == GetObjectsDepth.All || depth == GetObjectsDepth.Tables)
                        {
                            constraintColumnNamesValues.Add(GetConstraintColumnNames(
                                catalog, dbSchema, table, constraintName));
                            if (constraintType.ToUpper() == "FOREIGN KEY")
                            {
                                constraintColumnUsageValues.Add(GetConstraintsUsage(
                                    catalog, dbSchema, table, constraintName));
                            }
                            else
                            {
                                constraintColumnUsageValues.Add(null);
                            }
                        }
                        else
                        {
                            constraintColumnNamesValues.Add(null);
                            constraintColumnUsageValues.Add(null);
                        }
                    }
                }

                IArrowArray[] dataArrays = new IArrowArray[]
                {
                    constraintNameBuilder.Build(),
                    constraintTypeBuilder.Build(),
                    constraintColumnNamesValues.BuildListArrayForType(StringType.Default),
                    constraintColumnUsageValues.BuildListArrayForType(new StructType(StandardSchemas.UsageSchema))
                };

                StandardSchemas.ConstraintSchema.Validate(dataArrays);

                return new StructArray(
                    new StructType(StandardSchemas.ConstraintSchema),
                    length,
                    dataArrays,
                    nullBitmapBuffer.Build());
            }, ClassName + "." + nameof(GetConstraintSchema));
        }

        private StringArray GetConstraintColumnNames(
            string catalog,
            string dbSchema,
            string table,
            string constraintName)
        {
            return this.TraceActivity(activity =>
            {
                string query = string.Format("SELECT * FROM `{0}`.`{1}`.INFORMATION_SCHEMA.KEY_COLUMN_USAGE WHERE table_name = @tableName AND constraint_name = @constraintName ORDER BY ordinal_position",
               SanitizeIdentifier(catalog), SanitizeIdentifier(dbSchema));

                StringArray.Builder constraintColumnNamesBuilder = new StringArray.Builder();

                BigQueryResults? result = ExecuteQuery(query, new List<BigQueryParameter>
                {
                    new BigQueryParameter("tableName", BigQueryDbType.String, table),
                    new BigQueryParameter("constraintName", BigQueryDbType.String, constraintName),
                });

                if (result != null)
                {
                    foreach (BigQueryRow row in result)
                    {
                        string column = GetValue(row["column_name"]);
                        constraintColumnNamesBuilder.Append(column);
                    }
                }

                return constraintColumnNamesBuilder.Build();
            }, ClassName + "." + nameof(GetConstraintColumnNames));
        }

        private StructArray GetConstraintsUsage(
            string catalog,
            string dbSchema,
            string table,
            string constraintName)
        {
            return this.TraceActivity(activity =>
            {
                StringArray.Builder constraintFkCatalogBuilder = new StringArray.Builder();
                StringArray.Builder constraintFkDbSchemaBuilder = new StringArray.Builder();
                StringArray.Builder constraintFkTableBuilder = new StringArray.Builder();
                StringArray.Builder constraintFkColumnNameBuilder = new StringArray.Builder();
                ArrowBuffer.BitmapBuilder nullBitmapBuffer = new ArrowBuffer.BitmapBuilder();
                int length = 0;

                string query = string.Format("SELECT * FROM `{0}`.`{1}`.INFORMATION_SCHEMA.CONSTRAINT_COLUMN_USAGE WHERE constraint_name = @constraintName",
                   SanitizeIdentifier(catalog), SanitizeIdentifier(dbSchema));

                BigQueryResults? result = ExecuteQuery(query, new List<BigQueryParameter>
                {
                    new BigQueryParameter("constraintName", BigQueryDbType.String, constraintName),
                });

                if (result != null)
                {
                    foreach (BigQueryRow row in result)
                    {
                        string constraint_catalog = GetValue(row["constraint_catalog"]);
                        string constraint_schema = GetValue(row["constraint_schema"]);
                        string table_name = GetValue(row["table_name"]);
                        string column_name = GetValue(row["column_name"]);

                        constraintFkCatalogBuilder.Append(constraint_catalog);
                        constraintFkDbSchemaBuilder.Append(constraint_schema);
                        constraintFkTableBuilder.Append(table_name);
                        constraintFkColumnNameBuilder.Append(column_name);

                        nullBitmapBuffer.Append(true);
                        length++;
                    }
                }

                IArrowArray[] dataArrays = new IArrowArray[]
                {
                    constraintFkCatalogBuilder.Build(),
                    constraintFkDbSchemaBuilder.Build(),
                    constraintFkTableBuilder.Build(),
                    constraintFkColumnNameBuilder.Build()
                };
                StandardSchemas.UsageSchema.Validate(dataArrays);

                return new StructArray(
                    new StructType(StandardSchemas.UsageSchema),
                    length,
                    dataArrays,
                    nullBitmapBuffer.Build());
            }, ClassName + "." + nameof(GetConstraintsUsage));
        }

        /// <summary>
        /// Translates an ADBC search pattern into an equivalent regular expression, for the
        /// catalog and dataset patterns that are matched client-side against listing results
        /// rather than server-side by a SQL LIKE.
        /// </summary>
        /// <remarks>
        /// Only "%" and "_" carry meaning in an ADBC search pattern; every other character is
        /// literal, so each one is escaped rather than passed through to the regex engine. The
        /// match is case-sensitive so that these patterns behave the same way as the table and
        /// column patterns, which reach BigQuery as a case-sensitive LIKE.
        /// </remarks>
        internal static string PatternToRegEx(string? pattern)
        {
            if (pattern == null)
                return ".*";

            if (pattern.Length > MaxSearchPatternLength)
            {
                throw new AdbcException($"Search pattern exceeds the maximum allowed length of {MaxSearchPatternLength} characters.", AdbcStatusCode.InvalidArgument);
            }

            List<string> segments = new List<string>();
            StringBuilder segment = new StringBuilder();
            int i = 0;

            while (i < pattern.Length)
            {
                if (pattern[i] == '%' || pattern[i] == '_')
                {
                    // Collapse contiguous '%'/'_' runs into m dots + one '%' to avoid redundant '.*' loops.
                    int underscores = 0;
                    bool hasPercent = false;

                    while (i < pattern.Length && (pattern[i] == '%' || pattern[i] == '_'))
                    {
                        if (pattern[i] == '_')
                            underscores++;
                        else
                            hasPercent = true;
                        i++;
                    }

                    if (underscores == 1)
                        segment.Append('.');
                    else if (underscores > 1)
                        segment.Append(".{").Append(underscores.ToString(CultureInfo.InvariantCulture)).Append('}');

                    if (hasPercent)
                    {
                        segments.Add(segment.ToString());
                        segment.Clear();
                    }
                }
                else
                {
                    int literalStart = i;
                    while (i < pattern.Length && pattern[i] != '%' && pattern[i] != '_')
                        i++;

                    segment.Append(Regex.Escape(pattern.Substring(literalStart, i - literalStart)));
                }
            }

            segments.Add(segment.ToString());

            // (?s) lets '.' match newlines like SQL LIKE; \z anchors strictly to end of string.
            StringBuilder builder = new StringBuilder(@"(?s)\A");
            builder.Append(segments[0]);

            if (segments.Count > 1)
            {
                // Atomic groups prevent exponential backtracking across '%' wildcards on all .NET targets.
                for (int s = 1; s < segments.Count - 1; s++)
                {
                    builder.Append("(?>.*?").Append(segments[s]).Append(')');
                }

                builder.Append(".*").Append(segments[segments.Count - 1]);
            }

            builder.Append(@"\z");

            return builder.ToString();
        }

        private static Regex? CreateSearchPatternRegex(string? pattern) =>
            pattern == null
                ? null
                : new Regex(PatternToRegEx(pattern), RegexOptions.CultureInvariant, SearchPatternMatchTimeout);

        internal static bool IsSearchPatternMatch(Regex? regex, string input)
        {
            if (regex == null)
                return true;

            try
            {
                return regex.IsMatch(input);
            }
            catch (RegexMatchTimeoutException)
            {
                // Omit the inner exception so pattern and input strings are not exposed via exception properties.
                throw new AdbcException("Search pattern evaluation timed out.", AdbcStatusCode.Timeout);
            }
        }

        private string ToTypeName(string type, out string suffix)
        {
            suffix = string.Empty;

            int index = type.IndexOf("(");
            if (index == -1)
                index = type.IndexOf("<");

            string dataType = index == -1 ? type : type.Substring(0, index);

            if (index > -1)
                suffix = type.Substring(dataType.Length);

            return dataType;
        }

        private XdbcDataType ToXdbcDataType(string type)
        {
            switch (type)
            {
                case "INTEGER" or "INT64":
                    return XdbcDataType.XdbcDataType_XDBC_INTEGER;
                case "FLOAT" or "FLOAT64":
                    return XdbcDataType.XdbcDataType_XDBC_FLOAT;
                case "BOOL" or "BOOLEAN":
                    return XdbcDataType.XdbcDataType_XDBC_BIT;
                case "STRING" or "GEOGRAPHY" or "JSON":
                    return XdbcDataType.XdbcDataType_XDBC_VARCHAR;
                case "BYTES":
                    return XdbcDataType.XdbcDataType_XDBC_BINARY;
                case "DATETIME":
                    return XdbcDataType.XdbcDataType_XDBC_DATETIME;
                case "TIMESTAMP":
                    return XdbcDataType.XdbcDataType_XDBC_TIMESTAMP;
                case "TIME":
                    return XdbcDataType.XdbcDataType_XDBC_TIME;
                case "DATE":
                    return XdbcDataType.XdbcDataType_XDBC_DATE;
                case "RECORD" or "STRUCT":
                    return XdbcDataType.XdbcDataType_XDBC_VARBINARY;
                case "NUMERIC" or "DECIMAL" or "BIGNUMERIC" or "BIGDECIMAL":
                    return XdbcDataType.XdbcDataType_XDBC_NUMERIC;
                default:

                    // in SqlDecimal, an OverflowException is thrown for decimals with scale > 28
                    // so the XDBC type needs to map the SqlDecimal type
                    int decimalMaxScale = 28;

                    if (type.StartsWith("NUMERIC("))
                    {
                        ParsedDecimalValues parsedDecimalValues = ParsePrecisionAndScale(type);

                        if (parsedDecimalValues.Scale <= decimalMaxScale)
                            return XdbcDataType.XdbcDataType_XDBC_DECIMAL;
                        else
                            return XdbcDataType.XdbcDataType_XDBC_VARCHAR;
                    }

                    if (type.StartsWith("BIGNUMERIC("))
                    {
                        if (bool.Parse(this.properties[BigQueryParameters.LargeDecimalsAsString]))
                        {
                            return XdbcDataType.XdbcDataType_XDBC_VARCHAR;
                        }
                        else
                        {
                            ParsedDecimalValues parsedDecimalValues = ParsePrecisionAndScale(type);

                            if (parsedDecimalValues.Scale <= decimalMaxScale)
                                return XdbcDataType.XdbcDataType_XDBC_DECIMAL;
                            else
                                return XdbcDataType.XdbcDataType_XDBC_VARCHAR;
                        }
                    }

                    if (type.StartsWith("STRUCT"))
                        return XdbcDataType.XdbcDataType_XDBC_VARCHAR;

                    return XdbcDataType.XdbcDataType_XDBC_UNKNOWN_TYPE;
            }
        }

        public override Schema GetTableSchema(string? catalog, string? dbSchema, string tableName)
        {
            return this.TraceActivity(activity =>
            {
                string projectId = ResolveTableProjectId(catalog);
                string datasetId = SanitizeIdentifier(dbSchema);

                BigQueryTable? table = null;
                try
                {
                    Func<Task<BigQueryTable?>> func = () => Task.Run(() =>
                    {
                        return Client?.GetTable(projectId, datasetId, tableName);
                    });

                    table = ExecuteWithRetriesAsync<BigQueryTable?>(func, activity).GetAwaiter().GetResult();
                }
                catch (GoogleApiException ex) when (ex.HttpStatusCode == HttpStatusCode.NotFound)
                {
                    table = null;
                }
                catch (Exception ex) when (IsUnauthorizedException(ex, out GoogleApiException? googleEx))
                {
                    throw new AdbcException(googleEx!.Message, AdbcStatusCode.Unauthorized, ex);
                }

                List<Field> fields = new List<Field>();
                IList<TableFieldSchema>? schemaFields = table?.Schema?.Fields;

                if (schemaFields != null)
                {
                    for (int i = 0; i < schemaFields.Count; i++)
                    {
                        fields.Add(TableFieldToArrowField(schemaFields[i], ordinalPosition: i + 1));
                    }
                }

                return new Schema(fields, null);
            }, ClassName + "." + nameof(GetTableSchema));
        }

        private string ResolveTableProjectId(string? catalog)
        {
            if (!string.IsNullOrEmpty(catalog))
            {
                return SanitizeCatalogIdentifier(catalog);
            }

            if (this.properties.TryGetValue(BigQueryParameters.ProjectId, out string? configuredProjectId) &&
                !string.IsNullOrEmpty(configuredProjectId) &&
                !configuredProjectId.Equals(BigQueryConstants.DetectProjectId, StringComparison.OrdinalIgnoreCase))
            {
                return SanitizeCatalogIdentifier(configuredProjectId);
            }

            return this.ProjectId ?? string.Empty;
        }

        private Field TableFieldToArrowField(TableFieldSchema field, int? ordinalPosition = null)
        {
            string fieldName = field.Name ?? string.Empty;
            string fieldType = field.Type ?? string.Empty;

            IArrowType dataType;
            if ((string.Equals(fieldType, "RECORD", StringComparison.OrdinalIgnoreCase) ||
                 string.Equals(fieldType, "STRUCT", StringComparison.OrdinalIgnoreCase)) &&
                field.Fields != null && field.Fields.Count > 0)
            {
                List<Field> nestedFields = new List<Field>(field.Fields.Count);
                foreach (TableFieldSchema subfield in field.Fields)
                {
                    nestedFields.Add(TableFieldToArrowField(subfield));
                }

                dataType = new StructType(nestedFields);
            }
            else if ((string.Equals(fieldType, "NUMERIC", StringComparison.OrdinalIgnoreCase) ||
                      string.Equals(fieldType, "DECIMAL", StringComparison.OrdinalIgnoreCase)) &&
                     !fieldType.Contains("("))
            {
                int precision = field.Precision.HasValue ? (int)field.Precision.Value : 38;
                int scale = field.Scale.HasValue ? (int)field.Scale.Value : (field.Precision.HasValue ? 0 : 9);
                dataType = new Decimal128Type(precision, scale);
            }
            else if ((string.Equals(fieldType, "BIGNUMERIC", StringComparison.OrdinalIgnoreCase) ||
                      string.Equals(fieldType, "BIGDECIMAL", StringComparison.OrdinalIgnoreCase)) &&
                     !fieldType.Contains("("))
            {
                int precision = field.Precision.HasValue ? (int)field.Precision.Value : 76;
                int scale = field.Scale.HasValue ? (int)field.Scale.Value : (field.Precision.HasValue ? 0 : 38);
                dataType = new Decimal256Type(precision, scale);
            }
            else
            {
                dataType = SchemaFieldGenerator(fieldName, fieldType).Build().DataType;
            }

            bool isRepeated = string.Equals(field.Mode, "REPEATED", StringComparison.OrdinalIgnoreCase);
            if (isRepeated)
            {
                dataType = new ListType(dataType);
            }

            bool isNullable = !string.Equals(field.Mode, "REQUIRED", StringComparison.OrdinalIgnoreCase) && !isRepeated;

            Field.Builder fieldBuilder = new Field.Builder()
                .Name(fieldName)
                .DataType(dataType)
                .Nullable(isNullable);

            if (ordinalPosition.HasValue)
            {
                Dictionary<string, string> metaData = new Dictionary<string, string>
                {
                    { "PRIMARY_KEY", "" },
                    { "ORDINAL_POSITION", ordinalPosition.Value.ToString() },
                    { "DATA_TYPE", fieldType }
                };
                fieldBuilder.Metadata(metaData);
            }

            return fieldBuilder.Build();
        }

        private string GetValue(object value)
        {
            switch (value)
            {
                case string sValue:
                    return sValue;
                default:
                    if (value != null)
                    {
                        string? sValue = value.ToString();
                        return sValue ?? string.Empty;
                    }
                    throw new InvalidOperationException($"Cannot parse {value}");
            }
        }

        private Field.Builder SchemaFieldGenerator(string name, string type)
        {
            int index = type.IndexOf("(");
            index = index == -1 ? type.IndexOf("<") : Math.Max(index, type.IndexOf("<"));
            string dataType = index == -1 ? type : type.Substring(0, index);

            return GetFieldBuilder(name, type, dataType, index);
        }

        private Field.Builder GetFieldBuilder(string name, string type, string dataType, int index)
        {
            Field.Builder fieldBuilder = new Field.Builder();
            fieldBuilder.Name(name);

            switch (dataType)
            {
                case "INTEGER" or "INT64":
                    return fieldBuilder.DataType(Int64Type.Default);
                case "FLOAT" or "FLOAT64":
                    return fieldBuilder.DataType(DoubleType.Default);
                case "BOOL" or "BOOLEAN":
                    return fieldBuilder.DataType(BooleanType.Default);
                case "STRING" or "GEOGRAPHY" or "JSON":
                    return fieldBuilder.DataType(StringType.Default);
                case "BYTES":
                    return fieldBuilder.DataType(BinaryType.Default);
                // Match BigQueryStatement.TranslateType: BigQuery returns both types in microseconds.
                case "DATETIME":
                    return fieldBuilder.DataType(new TimestampType(TimeUnit.Microsecond, (string?)null));
                case "TIMESTAMP":
                    return fieldBuilder.DataType(new TimestampType(TimeUnit.Microsecond, "UTC"));
                case "TIME":
                    return fieldBuilder.DataType(Time64Type.Microsecond);
                case "DATE":
                    return fieldBuilder.DataType(Date32Type.Default);
                case "RECORD" or "STRUCT":
                    string fieldRecords = type.Substring(index + 1);
                    fieldRecords = fieldRecords.Remove(fieldRecords.Length - 1);
                    List<Field> nestedFields = new List<Field>();

                    foreach (string record in fieldRecords.Split(','))
                    {
                        string fieldRecord = record.Trim();
                        string fieldName = fieldRecord.Split(' ')[0];
                        string fieldType = fieldRecord.Split(' ')[1];
                        nestedFields.Add(SchemaFieldGenerator(fieldName, fieldType).Build());
                    }

                    return fieldBuilder.DataType(new StructType(nestedFields));
                case "NUMERIC" or "DECIMAL":
                    ParsedDecimalValues values128 = ParsePrecisionAndScale(type);
                    return fieldBuilder.DataType(new Decimal128Type(values128.Precision, values128.Scale));
                case "BIGNUMERIC" or "BIGDECIMAL":
                    ParsedDecimalValues values256 = ParsePrecisionAndScale(type);
                    return fieldBuilder.DataType(new Decimal256Type(values256.Precision, values256.Scale));
                case "ARRAY":
                    string arrayType = type.Substring(dataType.Length).Replace("<", "").Replace(">", "");
                    return GetFieldBuilder(name, type, arrayType, index);

                default: throw new InvalidOperationException($"{dataType} cannot be handled");
            }
        }

        private class ParsedDecimalValues
        {
            public int Precision { get; set; }
            public int Scale { get; set; }
        }

        private ParsedDecimalValues ParsePrecisionAndScale(string type)
        {
            if (string.IsNullOrWhiteSpace(type)) throw new ArgumentNullException(nameof(type));

            string[] values = type.Substring(type.IndexOf("(") + 1).TrimEnd(')').Split(",".ToCharArray());

            return new ParsedDecimalValues()
            {
                Precision = Convert.ToInt32(values[0]),
                Scale = Convert.ToInt32(values[1])
            };
        }

        public override IArrowArrayStream GetTableTypes()
        {
            StringArray.Builder tableTypesBuilder = new StringArray.Builder();
            tableTypesBuilder.AppendRange(BigQueryTableTypes.TableTypes);

            IArrowArray[] dataArrays = new IArrowArray[]
            {
                tableTypesBuilder.Build()
            };
            StandardSchemas.TableTypesSchema.Validate(dataArrays);

            return new BigQueryInfoArrowStream(StandardSchemas.TableTypesSchema, dataArrays);
        }

        /// <summary>
        /// Gets or sets the autocommit state. When set to false, creates a BigQuery session and
        /// begins a transaction. When set to true, commits any pending transaction and closes the session.
        /// </summary>
        public override bool AutoCommit
        {
            get => _sessionId == null;
            set
            {
                this.TraceActivity(activity =>
                {
                    activity?.AddBigQueryTag("autocommit.target", value);
                    if (_sessionId != null)
                    {
                        activity?.AddBigQueryTag("session_id", _sessionId);
                    }

                    if (value)
                    {
                        // Turning autocommit ON: commit pending transaction and close session
                        if (_sessionId == null)
                        {
                            throw new AdbcException("Autocommit is already enabled", AdbcStatusCode.InvalidState);
                        }

                        try
                        {
                            ExecuteSessionCommand("COMMIT TRANSACTION");
                        }
                        catch (Exception ex)
                        {
                            throw new AdbcException("Failed to commit transaction", AdbcStatusCode.InternalError, ex);
                        }

                        try
                        {
                            ExecuteSessionCommand($"CALL BQ.ABORT_SESSION('{_sessionId}')");
                        }
                        catch (Exception ex)
                        {
                            throw new AdbcException("Failed to close session", AdbcStatusCode.InternalError, ex);
                        }

                        activity?.AddEvent("session_closed");
                        _sessionId = null;
                    }
                    else
                    {
                        // Turning autocommit OFF: create session and begin transaction
                        if (_sessionId != null)
                        {
                            throw new AdbcException("Autocommit is already disabled", AdbcStatusCode.InvalidState);
                        }

                        BigQueryJob sessionJob;
                        try
                        {
                            sessionJob = ExecuteSessionCommand("SELECT 1", createSession: true);
                        }
                        catch (Exception ex)
                        {
                            throw new AdbcException("Failed to create session", AdbcStatusCode.InternalError, ex);
                        }

                        string? sessionId = sessionJob.Resource.Statistics?.SessionInfo?.SessionId;
                        if (string.IsNullOrEmpty(sessionId))
                        {
                            throw new AdbcException("Could not create session: no session info in job status", AdbcStatusCode.InternalError);
                        }

                        _sessionId = sessionId;
                        activity?.AddBigQueryTag("session_id", _sessionId);
                        activity?.AddEvent("session_created");

                        try
                        {
                            ExecuteSessionCommand("BEGIN TRANSACTION");
                        }
                        catch (Exception ex)
                        {
                            // Best-effort: abort the newly-created session so it doesn't leak server-side.
                            try
                            {
                                ExecuteSessionCommand($"CALL BQ.ABORT_SESSION('{_sessionId}')");
                            }
                            catch
                            {
                                // Ignore cleanup errors; original exception is more important.
                            }

                            _sessionId = null;
                            throw new AdbcException("Failed to begin transaction", AdbcStatusCode.InternalError, ex);
                        }

                        activity?.AddEvent("transaction_started");
                    }
                }, ClassName + ".set_" + nameof(AutoCommit));
            }
        }

        /// <summary>
        /// Commits the pending transaction and begins a new one.
        /// Only used when autocommit is disabled.
        /// </summary>
        public override void Commit()
        {
            this.TraceActivity(activity =>
            {
                if (_sessionId == null)
                {
                    throw new AdbcException("Cannot commit when autocommit is enabled", AdbcStatusCode.InvalidState);
                }

                activity?.AddBigQueryTag("session_id", _sessionId);

                try
                {
                    ExecuteSessionCommand("COMMIT TRANSACTION");
                }
                catch (Exception ex)
                {
                    throw new AdbcException("Failed to commit transaction", AdbcStatusCode.InternalError, ex);
                }

                activity?.AddEvent("transaction_committed");

                try
                {
                    ExecuteSessionCommand("BEGIN TRANSACTION");
                }
                catch (Exception ex)
                {
                    throw new AdbcException("Failed to begin new transaction after commit", AdbcStatusCode.InternalError, ex);
                }

                activity?.AddEvent("transaction_started");
            }, ClassName + "." + nameof(Commit));
        }

        /// <summary>
        /// Rolls back the pending transaction and begins a new one.
        /// Only used when autocommit is disabled.
        /// </summary>
        public override void Rollback()
        {
            this.TraceActivity(activity =>
            {
                if (_sessionId == null)
                {
                    throw new AdbcException("Cannot rollback when autocommit is enabled", AdbcStatusCode.InvalidState);
                }

                activity?.AddBigQueryTag("session_id", _sessionId);

                try
                {
                    ExecuteSessionCommand("ROLLBACK TRANSACTION");
                }
                catch (Exception ex)
                {
                    throw new AdbcException("Failed to rollback transaction", AdbcStatusCode.InternalError, ex);
                }

                activity?.AddEvent("transaction_rolled_back");

                try
                {
                    ExecuteSessionCommand("BEGIN TRANSACTION");
                }
                catch (Exception ex)
                {
                    throw new AdbcException("Failed to begin new transaction after rollback", AdbcStatusCode.InternalError, ex);
                }

                activity?.AddEvent("transaction_started");
            }, ClassName + "." + nameof(Rollback));
        }

        public override AdbcStatement CreateStatement()
        {
            if (Credential == null)
            {
                throw new AdbcException("A credential must be set", AdbcStatusCode.Unauthenticated);
            }

            if (Client == null)
            {
                Client = Open();
            }

            BigQueryStatement statement = new BigQueryStatement(this);
            statement.Options = ParseOptions();
            return statement;
        }

        private Dictionary<string, string> ParseOptions()
        {
            Dictionary<string, string> options = new Dictionary<string, string>();

            string[] statementOptions = new string[] {
                BigQueryParameters.AllowLargeResults,
                BigQueryParameters.UseLegacySQL,
                BigQueryParameters.LargeDecimalsAsString,
                BigQueryParameters.LargeResultsDataset,
                BigQueryParameters.LargeResultsDestinationTable,
                BigQueryParameters.MaxFetchConcurrency,
                BigQueryParameters.StatementType,
                BigQueryParameters.StatementIndex,
                BigQueryParameters.EvaluationKind,
                BigQueryParameters.UseLastStatement
            };

            foreach (string key in statementOptions)
            {
                if (this.properties.TryGetValue(key, out string? value))
                {
                    options[key] = value;
                }
            }

            return options;
        }

        protected override void Dispose(bool disposing)
        {
            if (_disposed)
            {
                return;
            }

            _disposed = true;

            if (disposing)
            {
                try
                {
                    if (_sessionId != null)
                    {
                        try
                        {
                            ExecuteSessionCommand($"CALL BQ.ABORT_SESSION('{_sessionId}')");
                        }
                        catch
                        {
                            // Best-effort session cleanup during disposal
                        }
                        _sessionId = null;
                    }

                    Client?.Dispose();
                    Client = null;
                }
                finally
                {
                    try
                    {
                        this.httpClient?.Dispose();
                    }
                    finally
                    {
                        try
                        {
                            this._fileActivityListener?.Dispose();
                        }
                        finally
                        {
                            try
                            {
                                s_activeTraceInstanceIds.TryRemove(_traceInstanceId, out _);
                                if (!string.IsNullOrEmpty(_tracesLocation))
                                {
                                    TryPruneClosedConnectionTraceFiles(_tracesLocation!);
                                    _tracesLocation = null;
                                }
                            }
                            finally
                            {
                                base.Dispose(disposing);
                            }
                        }
                    }
                }
            }
        }

        /// <summary>
        /// Matches a complete BigQuery project identifier (lowercase letters, digits, hyphens)
        /// or dataset identifier (including 4-part PCNT <c>catalog.namespace</c> identifiers).
        /// Both anchors are required - \A and \z rather than ^ and $, because .NET's $ also
        /// matches immediately before a trailing newline.
        /// </summary>
        private static readonly Regex s_catalogIdentifierRegex = new Regex(@"\A[a-zA-Z0-9_-]+\z", RegexOptions.CultureInvariant);
        private static readonly Regex s_identifierRegex = new Regex(@"\A[a-zA-Z0-9_-]+(\.[a-zA-Z0-9_-]+)?\z", RegexOptions.CultureInvariant);

        internal static string SanitizeCatalogIdentifier(string? input)
        {
            if (string.IsNullOrEmpty(input))
                return string.Empty;

            if (!s_catalogIdentifierRegex.IsMatch(input))
            {
                throw new AdbcException("catalog or dataset identifier is invalid", AdbcStatusCode.InvalidArgument);
            }

            return input!;
        }

        /// <summary>
        /// Validates a catalog or dataset identifier (including PCNT <c>catalog.namespace</c>
        /// dataset identifiers).
        /// </summary>
        internal static string SanitizeIdentifier(string? input)
        {
            if (string.IsNullOrEmpty(input))
                return string.Empty;

            if (!s_identifierRegex.IsMatch(input))
            {
                // The rejected value is deliberately omitted: it failed validation precisely
                // because it may contain characters - newlines and other control characters
                // among them - that would let it forge or split log/error output if embedded.
                throw new AdbcException("catalog or dataset identifier is invalid", AdbcStatusCode.InvalidArgument);
            }

            return input!;
        }

        /// <summary>
        /// Escapes an ADBC search pattern so that BigQuery's LIKE operator gives it the meaning
        /// the ADBC specification defines.
        /// </summary>
        /// <remarks>
        /// An ADBC search pattern gives special meaning to "%" (zero or more characters) and "_"
        /// (exactly one character) and nothing else - the specification states that escaping is
        /// not supported. BigQuery's LIKE additionally treats "\" as an escape character, so a
        /// backslash is doubled here to keep it literal. The two wildcards are deliberately left
        /// alone so they still reach LIKE as wildcards.
        /// </remarks>
        internal static string EscapeLikePattern(string pattern) => pattern.Replace("\\", "\\\\");

        /// <summary>
        /// Gets the access token from the token endpoint.
        /// </summary>
        /// <param name="clientId"></param>
        /// <param name="clientSecret"></param>
        /// <param name="refreshToken"></param>
        /// <param name="tokenEndpoint"></param>
        /// <returns></returns>
        private string? GetAccessToken(string clientId, string clientSecret, string refreshToken, string tokenEndpoint)
        {
            string body = string.Format(
                "grant_type=refresh_token&client_id={0}&client_secret={1}&refresh_token={2}",
                clientId,
                clientSecret,
                Uri.EscapeDataString(refreshToken));

            using HttpRequestMessage request = new HttpRequestMessage(HttpMethod.Post, tokenEndpoint);
            request.Headers.Add("Accept", "application/json");
            request.Content = new StringContent(body, Encoding.UTF8, "application/x-www-form-urlencoded");
            using HttpResponseMessage response = this.httpClient.SendAsync(request).GetAwaiter().GetResult();
            string responseBody = response.Content.ReadAsStringAsync().GetAwaiter().GetResult();

            // Google explains refusals (expired or revoked refresh tokens, for example) only in the
            // body, so surface it instead of collapsing to a bare status code.
            if (!response.IsSuccessStatusCode)
            {
                throw new AdbcException(
                    BuildTokenFailureMessage(response.StatusCode, responseBody),
                    AdbcStatusCode.Unauthenticated);
            }

            BigQueryTokenResponse? bigQueryTokenResponse = JsonSerializer.Deserialize<BigQueryTokenResponse>(responseBody);

            return bigQueryTokenResponse?.AccessToken;
        }

        internal static string BuildTokenFailureMessage(HttpStatusCode statusCode, string? responseBody)
        {
            string detail = string.IsNullOrWhiteSpace(responseBody) ? "no response body" : responseBody!.Trim();
            return $"The Google token endpoint returned {(int)statusCode} ({statusCode}): {detail}";
        }

        /// <summary>
        /// Exchanges the Entra token for a federated Google token at the Security Token Service.
        /// </summary>
        private string? TradeEntraIdTokenForBigQueryToken(string audience, string entraAccessToken, Activity? activity)
        {
            try
            {
                activity?.AddBigQueryTag(
                    WorkloadIdentityFederation.TagPrefix + WorkloadIdentityFederation.StsExchangeStep + ".audience",
                    audience);

                string json = CreateEntraStsRequestBody(audience, entraAccessToken);

                using HttpRequestMessage request = new HttpRequestMessage(HttpMethod.Post, StsTokenEndpoint)
                {
                    Content = new StringContent(json, Encoding.UTF8, "application/json")
                };

                string responseBody = WorkloadIdentityFederation.SendAsync(
                    this.httpClient,
                    request,
                    WorkloadIdentityFederation.StsExchangeStep,
                    "The Google Security Token Service",
                    activity,
                    default).GetAwaiter().GetResult();

                BigQueryStsTokenResponse? bigQueryTokenResponse = JsonSerializer.Deserialize<BigQueryStsTokenResponse>(responseBody);

                return bigQueryTokenResponse?.AccessToken;
            }
            catch (AdbcException)
            {
                // SendAsync already reports the endpoint, status, error code and correlation id.
                throw;
            }
            catch (Exception ex)
            {
                throw new AdbcException(
                    $"Unable to obtain access token from BigQuery. {ex.Message}",
                    AdbcStatusCode.Unauthenticated,
                    ex);
            }
        }

        internal static string CreateEntraStsRequestBody(string audience, string entraAccessToken)
        {
            var requestBody = new
            {
                scope = BigQueryConstants.EntraIdScope,
                subjectToken = entraAccessToken,
                audience = audience,
                grantType = BigQueryConstants.EntraGrantType,
                subjectTokenType = BigQueryConstants.AzureSubjectTokenType,
                requestedTokenType = BigQueryConstants.EntraRequestedTokenType
            };

            return JsonSerializer.Serialize(requestBody);
        }

        private void ValidateMockAuthForTestEndpoint(string parameterName)
        {
            if (!this.properties.TryGetValue(BigQueryParameters.AuthenticationType, out string? authType) ||
                !string.Equals(authType, BigQueryConstants.MockAuthenticationType, StringComparison.OrdinalIgnoreCase))
            {
                throw new ArgumentException(
                    $"The '{parameterName}' parameter can only be used when '{BigQueryParameters.AuthenticationType}' is '{BigQueryConstants.MockAuthenticationType}'.");
            }
        }

        internal static void ValidateTestEndpoint(string endpoint, string parameterName)
        {
            if (string.IsNullOrWhiteSpace(endpoint))
            {
                throw new ArgumentException($"The value '{endpoint}' for parameter '{parameterName}' is not a valid loopback endpoint (expected 'localhost[:port]', '127.0.0.1[:port]', or '[::1][:port]').");
            }

            foreach (char c in endpoint)
            {
                if (char.IsWhiteSpace(c) || char.IsControl(c) ||
                    c == '/' || c == '\\' || c == '?' || c == '#' || c == '@' || c == '%')
                {
                    throw new ArgumentException($"The value '{endpoint}' for parameter '{parameterName}' is not a valid loopback endpoint (expected 'localhost[:port]', '127.0.0.1[:port]', or '[::1][:port]').");
                }
            }

            string host;
            string? portPart = null;
            bool isBracketedIpv6 = false;

            if (endpoint[0] == '[')
            {
                isBracketedIpv6 = true;
                int closeBracket = endpoint.IndexOf(']');
                if (closeBracket <= 1)
                {
                    throw new ArgumentException($"The value '{endpoint}' for parameter '{parameterName}' is not a valid loopback endpoint (expected 'localhost[:port]', '127.0.0.1[:port]', or '[::1][:port]').");
                }

                host = endpoint.Substring(1, closeBracket - 1);
                int afterBracket = closeBracket + 1;
                if (afterBracket < endpoint.Length)
                {
                    if (endpoint[afterBracket] != ':' || afterBracket + 1 >= endpoint.Length)
                    {
                        throw new ArgumentException($"The value '{endpoint}' for parameter '{parameterName}' is not a valid loopback endpoint (expected 'localhost[:port]', '127.0.0.1[:port]', or '[::1][:port]').");
                    }

                    portPart = endpoint.Substring(afterBracket + 1);
                }
            }
            else
            {
                if (endpoint.IndexOf('[') >= 0 || endpoint.IndexOf(']') >= 0)
                {
                    throw new ArgumentException($"The value '{endpoint}' for parameter '{parameterName}' is not a valid loopback endpoint (expected 'localhost[:port]', '127.0.0.1[:port]', or '[::1][:port]').");
                }

                int colonIndex = endpoint.IndexOf(':');
                if (colonIndex >= 0)
                {
                    if (colonIndex == 0 || colonIndex == endpoint.Length - 1 || endpoint.IndexOf(':', colonIndex + 1) >= 0)
                    {
                        throw new ArgumentException($"The value '{endpoint}' for parameter '{parameterName}' is not a valid loopback endpoint (expected 'localhost[:port]', '127.0.0.1[:port]', or '[::1][:port]').");
                    }

                    host = endpoint.Substring(0, colonIndex);
                    portPart = endpoint.Substring(colonIndex + 1);
                }
                else
                {
                    host = endpoint;
                }
            }

            if (portPart != null)
            {
                if (portPart.Length == 0 || portPart[0] == '0' ||
                    !portPart.All(c => c >= '0' && c <= '9') ||
                    !int.TryParse(portPart, NumberStyles.None, CultureInfo.InvariantCulture, out int port) ||
                    port < 1 || port > 65535)
                {
                    throw new ArgumentException($"The value '{endpoint}' for parameter '{parameterName}' does not have a valid port (1-65535).");
                }
            }

            if (isBracketedIpv6)
            {
                if (!IPAddress.TryParse(host, out IPAddress? ipv6) ||
                    ipv6.AddressFamily != AddressFamily.InterNetworkV6 ||
                    !ipv6.Equals(IPAddress.IPv6Loopback) ||
                    !ipv6.ToString().Equals(host, StringComparison.Ordinal))
                {
                    throw new ArgumentException($"The value '{endpoint}' for parameter '{parameterName}' must target a loopback host ('localhost', '127.0.0.1', or '[::1]').");
                }

                return;
            }

            if (host.Equals("localhost", StringComparison.OrdinalIgnoreCase))
            {
                return;
            }

            if (IPAddress.TryParse(host, out IPAddress? ipv4) &&
                ipv4.AddressFamily == AddressFamily.InterNetwork &&
                IPAddress.IsLoopback(ipv4) &&
                ipv4.ToString().Equals(host, StringComparison.Ordinal))
            {
                return;
            }

            throw new ArgumentException($"The value '{endpoint}' for parameter '{parameterName}' must target a loopback host ('localhost', '127.0.0.1', or '[::1]').");
        }

        enum XdbcDataType
        {
            XdbcDataType_XDBC_UNKNOWN_TYPE = 0,
            XdbcDataType_XDBC_CHAR = 1,
            XdbcDataType_XDBC_NUMERIC = 2,
            XdbcDataType_XDBC_DECIMAL = 3,
            XdbcDataType_XDBC_INTEGER = 4,
            XdbcDataType_XDBC_SMALLINT = 5,
            XdbcDataType_XDBC_FLOAT = 6,
            XdbcDataType_XDBC_REAL = 7,
            XdbcDataType_XDBC_DOUBLE = 8,
            XdbcDataType_XDBC_DATETIME = 9,
            XdbcDataType_XDBC_INTERVAL = 10,
            XdbcDataType_XDBC_VARCHAR = 12,
            XdbcDataType_XDBC_DATE = 91,
            XdbcDataType_XDBC_TIME = 92,
            XdbcDataType_XDBC_TIMESTAMP = 93,
            XdbcDataType_XDBC_LONGVARCHAR = -1,
            XdbcDataType_XDBC_BINARY = -2,
            XdbcDataType_XDBC_VARBINARY = -3,
            XdbcDataType_XDBC_LONGVARBINARY = -4,
            XdbcDataType_XDBC_BIGINT = -5,
            XdbcDataType_XDBC_TINYINT = -6,
            XdbcDataType_XDBC_BIT = -7,
            XdbcDataType_XDBC_WCHAR = -8,
            XdbcDataType_XDBC_WVARCHAR = -9,
        }
    }
}
