// Copyright 2016-2018 Confluent Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
// Refer to LICENSE for more information.

using Newtonsoft.Json;
using Newtonsoft.Json.Linq;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Text.RegularExpressions;
using System.Threading.Tasks;
using X509Certificate2 = System.Security.Cryptography.X509Certificates.X509Certificate2;

using System.Net.Security;
using System.Security.Cryptography.X509Certificates;


namespace Confluent.SchemaRegistry
{
    public class RestService : IRestService
    {
        private readonly List<SchemaReference> EmptyReferencesList = new List<SchemaReference>();

        private static readonly string acceptHeader = string.Join(", ", Versions.PreferredResponseTypes);

        public const int DefaultMaxRetries = 3;

        public const int DefaultRetriesWaitMs = 1000;

        public const int DefaultRetriesMaxWaitMs = 20000;

        public const int DefaultMaxConnectionsPerServer = 20;

        /// <summary>
        ///     Gets the client version header value in the format "dotnet/{version}".
        /// </summary>
        private static string GetClientVersionHeaderValue()
        {
            // Use the version set in the csproj file, currently in <VersionPrefix> property.
            var version = typeof(RestService).Assembly.GetName().Version;
            if (version == null)
            {
                return "dotnet/unknown";
            }
            return $"dotnet/{version.Major}.{version.Minor}.{version.Build}";
        }

        /// <summary>
        ///     The index of the last client successfully used (or random if none worked).
        /// </summary>
        private int lastClientUsed;

        private object lastClientUsedLock = new object();

        /// <summary>
        ///     HttpClient instances corresponding to each provided schema registry Uri.
        /// </summary>
        private readonly List<HttpClient> clients;

        /// <summary>
        ///     HTTP request authentication value provider
        /// </summary>
        private readonly IAuthenticationHeaderValueProvider authenticationHeaderValueProvider;

        private int maxRetries;

        private int retriesWaitMs;

        private int retriesMaxWaitMs;

        private static readonly
            Dictionary<string, Func<
                        IAuthenticationHeaderValueProvider,
                        IEnumerable<KeyValuePair<string, string>>,
                        IAuthenticationBearerHeaderValueProviderBuilder>>
                bearerAuthenticationHeaderValueProviderBuilders =
            new Dictionary<string, Func<
                        IAuthenticationHeaderValueProvider,
                        IEnumerable<KeyValuePair<string, string>>,
                        IAuthenticationBearerHeaderValueProviderBuilder>>()
                {
                    {"STATIC_TOKEN", (authenticationHeaderValueProvider, config) =>
                        new StaticAuthenticationHeaderValueProviderBuilder(authenticationHeaderValueProvider, config) },
                    {"CUSTOM", (authenticationHeaderValueProvider, config) =>
                        new CustomAuthenticationHeaderValueProviderBuilder(authenticationHeaderValueProvider, config) },
                    {"OAUTHBEARER", (authenticationHeaderValueProvider, config) =>
                        new BearerAuthenticationHeaderValueProviderBuilder(authenticationHeaderValueProvider, config) },
                    {"OAUTHBEARER_AZURE_IMDS", (authenticationHeaderValueProvider, config) =>
                        new AzureIMDSBearerAuthenticationHeaderValueProviderBuilder(authenticationHeaderValueProvider, config) }
                };

        /// <summary>
        ///     Initializes a new instance of the RestService class.
        /// </summary>
        public RestService(string schemaRegistryUrl, int timeoutMs,
            IAuthenticationHeaderValueProvider authenticationHeaderValueProvider, List<X509Certificate2> certificates,
            bool enableSslCertificateVerification, List<X509Certificate2> sslCaCertificates = null, IWebProxy proxy = null,
            int maxRetries = DefaultMaxRetries, int retriesWaitMs = DefaultRetriesWaitMs,
            int retriesMaxWaitMs = DefaultRetriesMaxWaitMs, int maxConnectionsPerServer = DefaultMaxConnectionsPerServer)
        {
            this.authenticationHeaderValueProvider = authenticationHeaderValueProvider;
            this.maxRetries = maxRetries;
            this.retriesWaitMs = retriesWaitMs;
            this.retriesMaxWaitMs = retriesMaxWaitMs;

            // For .NET 6 and later, use SocketsHttpHandler to support connection pooling
#if NET6_0_OR_GREATER
            this.clients = schemaRegistryUrl
                .Split(',')
                .Select(SanitizeUri) // need http or https - use http if not present
                .Select(client => new HttpClient(CreateSocketsHandler(certificates, enableSslCertificateVerification, sslCaCertificates, proxy, maxConnectionsPerServer, timeoutMs))
                {
                    BaseAddress = new Uri(client, UriKind.Absolute),
                    // ConnectTimeout (set on the handler) only bounds establishing
                    // the connection. Also bound the whole request lifetime so a
                    // server that accepts the connection but never responds times
                    // out at the configured value rather than the default ~100s.
                    Timeout = TimeSpan.FromMilliseconds(timeoutMs),
                })
                .ToList();
#else
            this.clients = schemaRegistryUrl
                .Split(',')
                .Select(SanitizeUri) // need http or https - use http if not present.
                .Select(uri => new HttpClient(CreateHandler(certificates, enableSslCertificateVerification, sslCaCertificates, proxy, maxConnectionsPerServer))
                {
                    BaseAddress = new Uri(uri, UriKind.Absolute), Timeout = TimeSpan.FromMilliseconds(timeoutMs)
                })
                .ToList();
#endif
        }

        private static string SanitizeUri(string uri)
        {
            var sanitized = uri.StartsWith("http", StringComparison.Ordinal) ? uri : $"http://{uri}";
            return $"{sanitized.TrimEnd('/')}/";
        }

#if NET6_0_OR_GREATER
        private static SocketsHttpHandler CreateSocketsHandler(List<X509Certificate2> certificates,
            bool enableSslCertificateVerification, List<X509Certificate2> sslCaCertificates,
            IWebProxy proxy, int maxConnectionsPerServer, int timeoutMs)
        {
            var handler = new SocketsHttpHandler();

            // Configure the max number of connections to support connection pooling
            handler.MaxConnectionsPerServer = maxConnectionsPerServer;
            // Configure the timeout for establishing the connection
            // Note this excludes the time for the request to acquire a connection slot from the connection pool
            handler.ConnectTimeout = TimeSpan.FromMilliseconds(timeoutMs);

            if (proxy != null)
            {
                handler.Proxy = proxy;
            }
            if (!enableSslCertificateVerification)
            {
                handler.SslOptions.RemoteCertificateValidationCallback = (_, __, ___, ____) => { return true; };
            }
            else if (sslCaCertificates != null && sslCaCertificates.Count > 0)
            {
                handler.SslOptions.RemoteCertificateValidationCallback = (_, __, chain, policyErrors) => {
                    if (policyErrors == SslPolicyErrors.None)
                    {
                        return true;
                    }

                    if (chain == null || chain.ChainElements.Count == 0)
                    {
                        return false;
                    }

                    // Check if any certificate in the chain matches any of the trusted CA certificates.
                    // This supports multi-certificate PEM bundles (e.g. full CA chains with root + intermediates).
                    foreach (var chainElement in chain.ChainElements)
                    {
                        var chainCertHash = chainElement.Certificate.GetCertHash();
                        foreach (var caCert in sslCaCertificates)
                        {
                            if (chainCertHash.SequenceEqual(caCert.GetCertHash()))
                            {
                                return true;
                            }
                        }
                    }
                    return false;
                };
            }

            if (certificates.Count > 0)
            {
                handler.SslOptions.ClientCertificates = new X509CertificateCollection(certificates.ToArray());
            }
            return handler;
        }
#endif
        private static HttpClientHandler CreateHandler(List<X509Certificate2> certificates,
            bool enableSslCertificateVerification, List<X509Certificate2> sslCaCertificates,
            IWebProxy proxy, int maxConnectionsPerServer)
        {
            var handler = new HttpClientHandler();

            if (proxy != null)
            {
                handler.Proxy = proxy;
            }

            if (!enableSslCertificateVerification)
            {
                handler.ServerCertificateCustomValidationCallback = (_, __, ___, ____) => { return true; };
            }
            else if (sslCaCertificates != null && sslCaCertificates.Count > 0)
            {
                handler.ServerCertificateCustomValidationCallback = (_, __, chain, policyErrors) => {

                    if (policyErrors == SslPolicyErrors.None)
                    {
                        return true;
                    }

                    if (chain == null || chain.ChainElements.Count == 0)
                    {
                        return false;
                    }

                    // Check if any certificate in the chain matches any of the trusted CA certificates.
                    // This supports multi-certificate PEM bundles (e.g. full CA chains with root + intermediates).
                    foreach (var chainElement in chain.ChainElements)
                    {
                        var chainCertHash = chainElement.Certificate.GetCertHash();
                        foreach (var caCert in sslCaCertificates)
                        {
                            if (chainCertHash.SequenceEqual(caCert.GetCertHash()))
                            {
                                return true;
                            }
                        }
                    }
                    return false;
                };
            }

            if (certificates.Count > 0)
            {
                handler.ClientCertificateOptions = ClientCertificateOption.Manual;
                certificates.ForEach(c => handler.ClientCertificates.Add(c));
            }

            return handler;
        }

        private RegisteredSchema SanitizeRegisteredSchema(RegisteredSchema schema)
        {
            if (schema.References == null)
            {
                // The JSON responses from Schema Registry does not include
                // a references list if there are no references, which means
                // schema.References will be null here in that case. It's
                // semantically better if this is an empty list however, so
                // expose that.
                schema.References = EmptyReferencesList;
            }

            return schema;
        }

        private Schema SanitizeSchema(Schema schema)
        {
            if (schema.References == null)
            {
                // The JSON response from Schema Registry does not include
                // a references list if there are no references, which means
                // schema.References will be null here in that case. It's
                // semantically better if this is an empty list however, so
                // expose that.
                schema.References = EmptyReferencesList;
            }

            if (schema.SchemaType_String == null)
            {
                // The JSON response from Schema Registry does not include
                // schemaType in the avro case (only).
                schema.SchemaType = SchemaType.Avro;
            }

            return schema;
        }


        #region Base Requests

        private async Task<HttpResponseMessage> ExecuteOnOneInstanceAsync(Func<Task<HttpRequestMessage>> createRequest)
        {
            // There may be many base urls - roll until one is found that works.
            //
            // Start with the last client that was used by this method, which only gets set on
            // success, so it's probably going to work.
            //
            // Otherwise, try every client until a successful call is made (true even under
            // concurrent access).

            string aggregatedErrorMessage = null;
            List<Exception> aggregatedExceptions = new List<Exception>();
            HttpResponseMessage response = null;
            bool firstError = true;

            // The status and error code of the most recent attempt, if that attempt
            // received a response from Schema Registry rather than failing at the
            // network level. Retained so that a retriable error response (e.g. 503)
            // surfaces as a SchemaRegistryException once every URL is exhausted,
            // rather than as an HttpRequestException with the status available only
            // as text. Reset on a network-level failure, so the exception that is
            // thrown always describes the last attempt.
            HttpStatusCode? lastResponseStatus = null;
            int lastResponseErrorCode = -1;

            int startClientIndex;
            lock (lastClientUsedLock)
            {
                startClientIndex = this.lastClientUsed;
            }

            int loopIndex = startClientIndex;
            int clientIndex = -1; // prevent uninitialized variable compiler error.
            bool finished = false;
            for (; loopIndex < clients.Count + startClientIndex && !finished; ++loopIndex)
            {
                clientIndex = loopIndex % clients.Count;

                try
                {
                    response = await SendRequest(clients[clientIndex], createRequest).ConfigureAwait(false);

                    if (IsSuccess((int)response.StatusCode))
                    {
                        lock (lastClientUsedLock)
                        {
                            this.lastClientUsed = clientIndex;
                        }

                        return response;
                    }

                    string message = "";
                    int errorCode = -1;
                    string body = null;
                    Exception parseException = null;

                    if (!IsRetriable((int)response.StatusCode))
                    {
                        try
                        {
                            JObject errorObject = null;
                            //save the text first before parsing
                            body = await response.Content.ReadAsStringAsync()
                                .ConfigureAwait(continueOnCapturedContext: false);
                            //parse text
                            errorObject = JObject.Parse(body);
                            message = errorObject.Value<string>("message");
                            errorCode = errorObject.Value<int>("error_code");
                        }
                        catch (Exception e) when (!(e is OperationCanceledException))
                        {
                            parseException = e;
                            // consider an unauthorized response from any server to be conclusive.
                            if (response.StatusCode == HttpStatusCode.Unauthorized)
                            {
                                finished = true;
                                throw new HttpRequestException($"Unauthorized", e);
                            }
                        }
                        var statusCode = response.StatusCode;
                        response.Dispose();
                        response = null;
                        if (string.IsNullOrWhiteSpace(message))
                        {
                            // Not a Schema Registry error, e.g. an HTML page from a proxy:
                            // the body is the only clue to what answered. Keep any error_code
                            // it did carry (a missing one reads as 0).
                            throw new SchemaRegistryException(
                                DescribeNonSchemaRegistryResponse(statusCode, body),
                                statusCode, errorCode == 0 ? -1 : errorCode, parseException);
                        }
                        throw new SchemaRegistryException(message, statusCode, errorCode);
                    }

                    if (!firstError)
                    {
                        aggregatedErrorMessage += "; ";
                    }

                    firstError = false;

                    bool parsedErrorBody;
                    try
                    {
                        body = await response.Content.ReadAsStringAsync()
                            .ConfigureAwait(continueOnCapturedContext: false);
                        var errorObject = JObject.Parse(body);
                        message = errorObject.Value<string>("message");
                        errorCode = errorObject.Value<int>("error_code");
                        parsedErrorBody = !string.IsNullOrWhiteSpace(message);
                    }
                    catch (Exception e) when (!(e is OperationCanceledException))
                    {
                        // A cancellation is not a malformed body: let it reach the
                        // handler below, which treats it as a network error and
                        // preserves it as the inner exception.
                        parsedErrorBody = false;
                    }

                    aggregatedErrorMessage += parsedErrorBody
                        ? $"[{clients[clientIndex].BaseAddress}] {response.StatusCode} {errorCode} {message}"
                        : $"[{clients[clientIndex].BaseAddress}] {response.StatusCode}: response body {FormatResponseBody(body)}";

                    lastResponseStatus = response.StatusCode;
                    lastResponseErrorCode = parsedErrorBody || errorCode != 0 ? errorCode : -1;

                    // Retriable status: dispose this response before failing over to
                    // the next URL so its connection isn't leaked across attempts.
                    response.Dispose();
                    response = null;
                }
                catch (HttpRequestException e)
                {
                    // don't retry error responses originating from Schema Registry.
                    if (e is SchemaRegistryException)
                    {
                        throw;
                    }

                    // Dispose any response held from this (or a prior) attempt so its
                    // connection isn't leaked before failing over to the next URL.
                    response?.Dispose();
                    response = null;
                    lastResponseStatus = null;

                    if (!firstError)
                    {
                        aggregatedErrorMessage += "; ";
                    }

                    firstError = false;

                    aggregatedErrorMessage += $"[{clients[clientIndex].BaseAddress}] HttpRequestException: {e.Message}";
                    aggregatedExceptions.Add(e);
                }
                catch (OperationCanceledException e)
                {
                    // A request timeout surfaces as TaskCanceledException /
                    // OperationCanceledException rather than HttpRequestException.
                    // Treat it like a network error and fail over to the next URL
                    // instead of letting it propagate immediately.

                    // Dispose any response created before the cancellation (e.g. a
                    // timeout while reading the response content) so its connection
                    // isn't leaked.
                    response?.Dispose();
                    response = null;
                    lastResponseStatus = null;

                    if (!firstError)
                    {
                        aggregatedErrorMessage += "; ";
                    }

                    firstError = false;

                    aggregatedErrorMessage += $"[{clients[clientIndex].BaseAddress}] {e.GetType().Name}: {e.Message}";
                    aggregatedExceptions.Add(e);
                }
            }

            Exception innerException = aggregatedExceptions.Count == 0
                ? null
                : aggregatedExceptions.Count == 1
                    ? aggregatedExceptions[0]
                    : new AggregateException(aggregatedExceptions);

            if (lastResponseStatus.HasValue)
            {
                // The last attempt received an error response from Schema Registry
                // with a retriable status (non-retriable statuses throw above), and
                // every URL has now been tried. Report it the same way as any other
                // error response, so that callers can inspect Status / ErrorCode
                // instead of parsing the message.
                throw new SchemaRegistryException(
                    aggregatedErrorMessage, lastResponseStatus.Value, lastResponseErrorCode, innerException);
            }

            throw new HttpRequestException(aggregatedErrorMessage, innerException);
        }

        internal Func<int, Task> RetryDelayAsync { get; set; } = delayMs => Task.Delay(delayMs);

        private async Task<HttpResponseMessage> SendRequest(
            HttpClient client, Func<Task<HttpRequestMessage>> createRequest)
        {
            int attempts = Math.Max(1, maxRetries);
            HttpResponseMessage response = null;
            for (int i = 0; i < attempts; i++)
            {
                try
                {
                    // Dispose the request (and its content) per attempt, including
                    // when SendAsync throws and we retry, so resources don't
                    // accumulate across retries.
                    using var request = await createRequest().ConfigureAwait(false);
                    response = await client
                        .SendAsync(request)
                        .ConfigureAwait(continueOnCapturedContext: false);
                }
                catch (Exception e) when (IsRetriableException(e) && i < attempts - 1)
                {
                    // The request failed before a response was received: a
                    // connection failure (HttpRequestException) or a request
                    // timeout (TaskCanceledException / OperationCanceledException).
                    // Once retries are exhausted the exception propagates so the
                    // caller can fail over to the next URL.
                    await RetryDelayAsync(RetryUtility.CalculateRetryDelay(retriesWaitMs, retriesMaxWaitMs, i))
                        .ConfigureAwait(false);
                    continue;
                }

                if (IsSuccess((int)response.StatusCode) || !IsRetriable((int)response.StatusCode) || i == attempts - 1)
                {
                    return response;
                }

                response.Dispose();
                response = null;
                await RetryDelayAsync(RetryUtility.CalculateRetryDelay(retriesWaitMs, retriesMaxWaitMs, i))
                    .ConfigureAwait(false);
            }
            return response;
        }

        private static bool IsSuccess(int statusCode)
        {
            return statusCode >= 200 && statusCode < 300;
        }

        private static bool IsRetriableException(Exception e)
        {
            // Network-level failures that occur before/instead of an HTTP
            // response: connection failures surface as HttpRequestException,
            // and request timeouts surface as TaskCanceledException /
            // OperationCanceledException. SchemaRegistryException derives from
            // HttpRequestException but represents a server response, so it must
            // not be treated as a network error.
            return (e is HttpRequestException && !(e is SchemaRegistryException))
                || e is OperationCanceledException;
        }

        private static bool IsRetriable(int statusCode)
        {
            return statusCode == 408 || statusCode == 429 ||
                   statusCode == 500 || statusCode == 502 || statusCode == 503 || statusCode == 504;
        }

        private const int MaxResponseBodyCharsInMessage = 500;

        /// <summary>
        ///     The message for a response whose body is not a Schema Registry response, e.g. an
        ///     HTML page from a proxy or from a web app at the configured URL.
        /// </summary>
        private static string DescribeNonSchemaRegistryResponse(HttpStatusCode status, string body)
            => $"Received an HTTP {(int)status} response that did not come from Schema Registry: its body is " +
               "not a Schema Registry response. Check the configured Schema Registry URL and any proxy or " +
               $"gateway in between. Response body: {FormatResponseBody(body)}";

        /// <summary>
        ///     Parses the body of a successful response. A body that is not JSON (e.g. an HTML
        ///     page served with 200 by a web app at the configured URL) is reported like an error
        ///     response that did not come from Schema Registry, rather than as a bare parse error.
        /// </summary>
        private static async Task<JToken> ParseSuccessResponseAsync(HttpResponseMessage response, Func<string, JToken> parse)
        {
            string body;
            try
            {
                body = await response.Content.ReadAsStringAsync().ConfigureAwait(continueOnCapturedContext: false);
            }
            catch (Exception e) when (!(e is OperationCanceledException))
            {
                // e.g. an unknown charset; as for an error response, a cancellation propagates.
                throw new SchemaRegistryException(
                    DescribeNonSchemaRegistryResponse(response.StatusCode, null), response.StatusCode, -1, e);
            }
            try
            {
                return parse(body);
            }
            catch (JsonReaderException e)
            {
                throw new SchemaRegistryException(
                    DescribeNonSchemaRegistryResponse(response.StatusCode, body), response.StatusCode, -1, e);
            }
        }

        /// <summary>
        ///     Formats the body of a response that is not a Schema Registry response
        ///     for an exception message: on one line (so it cannot forge log lines) and
        ///     truncated.
        /// </summary>
        private static string FormatResponseBody(string body)
        {
            if (body == null) return "(could not be read)";
            var text = Regex.Replace(body, @"[\s\p{Cc}]+", " ").Trim();
            if (text.Length == 0) return "(empty)";
            if (text.Length <= MaxResponseBodyCharsInMessage) return $"'{text}'";
            // Don't cut a surrogate pair (e.g. an emoji) in half.
            var length = char.IsHighSurrogate(text[MaxResponseBodyCharsInMessage - 1])
                ? MaxResponseBodyCharsInMessage - 1
                : MaxResponseBodyCharsInMessage;
            return $"'{text.Substring(0, length)}' ... [truncated {text.Length - length} characters]";
        }

        /// <remarks>
        ///     Used for end points that return a json object { ... }
        /// </remarks>
        protected async Task<T> RequestAsync<T>(string endPoint, HttpMethod method, params object[] jsonBody)
        {
            using (var response = await ExecuteOnOneInstanceAsync(() => CreateRequest(endPoint, method, jsonBody))
                       .ConfigureAwait(continueOnCapturedContext: false))
            {
                var json = await ParseSuccessResponseAsync(response, JObject.Parse)
                    .ConfigureAwait(continueOnCapturedContext: false);
                T t = json.ToObject<T>(JsonSerializer.Create());
                return t;
            }
        }

        /// <remarks>
        ///     Used for end points that return a json array [ ... ]
        /// </remarks>
        protected async Task<List<T>> RequestListOfAsync<T>(string endPoint, HttpMethod method, params object[] jsonBody)
        {
            using (var response = await ExecuteOnOneInstanceAsync(() => CreateRequest(endPoint, method, jsonBody))
                       .ConfigureAwait(continueOnCapturedContext: false))
            {
                return (await ParseSuccessResponseAsync(response, JArray.Parse)
                         .ConfigureAwait(continueOnCapturedContext: false))
                    .ToObject<List<T>>(JsonSerializer.Create());
            }
        }

        /// <remarks>
        ///     Used for end points that return no content (void response)
        /// </remarks>
        protected async Task RequestVoidAsync(string endPoint, HttpMethod method, params object[] jsonBody)
        {
            using (await ExecuteOnOneInstanceAsync(() => CreateRequest(endPoint, method, jsonBody))
                       .ConfigureAwait(continueOnCapturedContext: false))
            {
                // Response is intentionally ignored for void endpoints
            }
        }

        private async Task<HttpRequestMessage> CreateRequest(string endPoint, HttpMethod method, params object[] jsonBody)
        {
            HttpRequestMessage request = new HttpRequestMessage(method, endPoint);
            request.Headers.Add("Accept", acceptHeader);
            request.Headers.Add("Confluent-Accept-Unknown-Properties", "true");
            if (jsonBody.Length != 0)
            {
                string stringContent = string.Join("\n", jsonBody.Select(x => JsonConvert.SerializeObject(x)));
                var content = new StringContent(stringContent, System.Text.Encoding.UTF8,
                    Versions.SchemaRegistry_V1_JSON);
                content.Headers.ContentType.CharSet = string.Empty;
                request.Content = content;
            }

            request.Headers.Add("Confluent-Client-Version", GetClientVersionHeaderValue());

            if (authenticationHeaderValueProvider != null)
            {
                if (authenticationHeaderValueProvider is IAuthenticationBearerHeaderValueProvider bearerProvider)
                {
                    if (bearerProvider.NeedsInitOrRefresh())
                    {
                        await bearerProvider.InitOrRefreshAsync().ConfigureAwait(continueOnCapturedContext: false);
                    }

                    var identityPool = bearerProvider.GetIdentityPool();
                    if (!string.IsNullOrEmpty(identityPool))
                    {
                        request.Headers.Add("Confluent-Identity-Pool-Id", identityPool);
                    }
                    request.Headers.Add("target-sr-cluster", bearerProvider.GetLogicalCluster());
                }
                request.Headers.Authorization = authenticationHeaderValueProvider.GetAuthenticationHeader();
            }

            return request;
        }

        #endregion Base Requests

        #region Schemas

        public async Task<Schema> GetSchemaAsync(int id, string format)
            => SanitizeSchema(
                (await RequestAsync<Schema>($"schemas/ids/{id}{(format != null ? "?format=" + format : "")}",
                        HttpMethod.Get)
                    .ConfigureAwait(continueOnCapturedContext: false)));

        public async Task<Schema> GetSchemaBySubjectAndIdAsync(string subject, int id, string format)
            => SanitizeSchema(
                (await RequestAsync<Schema>($"schemas/ids/{id}?subject={(subject != null ? Uri.EscapeDataString(subject) : "")}{(format != null ? "&format=" + format : "")}",
                        HttpMethod.Get)
                    .ConfigureAwait(continueOnCapturedContext: false)));

        public async Task<Schema> GetSchemaByGuidAsync(string guid, string format)
            => SanitizeSchema(
                (await RequestAsync<Schema>($"schemas/guids/{guid}{(format != null ? "?format=" + format : "")}",
                        HttpMethod.Get)
                    .ConfigureAwait(continueOnCapturedContext: false)));

        #endregion Schemas

        #region Subjects

        public async Task<List<string>> GetSubjectsAsync()
            => await RequestListOfAsync<string>("subjects", HttpMethod.Get)
                .ConfigureAwait(continueOnCapturedContext: false);

        public async Task<List<int>> GetSubjectVersionsAsync(string subject)
            => await RequestListOfAsync<int>($"subjects/{Uri.EscapeDataString(subject)}/versions", HttpMethod.Get)
                .ConfigureAwait(continueOnCapturedContext: false);

        public async Task<RegisteredSchema> GetSchemaAsync(string subject, int version, bool ignoreDeletedSchemas = true)
            => SanitizeRegisteredSchema(
                await RequestAsync<RegisteredSchema>($"subjects/{Uri.EscapeDataString(subject)}/versions/{version}?deleted={!ignoreDeletedSchemas}",
                        HttpMethod.Get)
                    .ConfigureAwait(continueOnCapturedContext: false));

        public async Task<RegisteredSchema> GetLatestSchemaAsync(string subject)
            => SanitizeRegisteredSchema(
                await RequestAsync<RegisteredSchema>($"subjects/{Uri.EscapeDataString(subject)}/versions/latest",
                        HttpMethod.Get)
                    .ConfigureAwait(continueOnCapturedContext: false));

        public async Task<RegisteredSchema> GetLatestWithMetadataAsync(string subject, IDictionary<string, string> metadata, bool ignoreDeletedSchemas)
            => SanitizeRegisteredSchema(
                await RequestAsync<RegisteredSchema>($"subjects/{Uri.EscapeDataString(subject)}/metadata?{getKeyValuePairs(metadata)}&deleted={!ignoreDeletedSchemas}",
                        HttpMethod.Get)
                    .ConfigureAwait(continueOnCapturedContext: false));

        private string getKeyValuePairs(IDictionary<string, string> metadata)
        {
            return string.Join("&", metadata.Select(x => $"key={x.Key}&value={x.Value}"));
        }

        public async Task<int> RegisterSchemaAsync(string subject, Schema schema, bool normalize)
            => RegisterSchemaWithResponseAsync(subject, schema, normalize).Id;

        public async Task<RegisteredSchema> RegisterSchemaWithResponseAsync(string subject, Schema schema, bool normalize)
            => (await RequestAsync<RegisteredSchema>(
                    $"subjects/{Uri.EscapeDataString(subject)}/versions?normalize={normalize}", HttpMethod.Post,
                    schema)
                .ConfigureAwait(continueOnCapturedContext: false));

        // Checks whether a schema has been registered under a given subject.
        public async Task<RegisteredSchema> LookupSchemaAsync(string subject, Schema schema, bool ignoreDeletedSchemas,
            bool normalize)
            => await RequestAsync<RegisteredSchema>(
                    $"subjects/{Uri.EscapeDataString(subject)}?normalize={normalize}&deleted={!ignoreDeletedSchemas}",
                    HttpMethod.Post, schema)
                .ConfigureAwait(continueOnCapturedContext: false);

        #endregion Subjects

        #region Compatibility

        public async Task<bool> TestCompatibilityAsync(string subject, int versionId, Schema schema)
            => (await RequestAsync<CompatibilityCheck>(
                    $"compatibility/subjects/{Uri.EscapeDataString(subject)}/versions/{versionId}", HttpMethod.Post,
                    schema)
                .ConfigureAwait(continueOnCapturedContext: false)).IsCompatible;


        public async Task<bool> TestLatestCompatibilityAsync(string subject, Schema schema)
            => (await RequestAsync<CompatibilityCheck>(
                    $"compatibility/subjects/{Uri.EscapeDataString(subject)}/versions/latest", HttpMethod.Post,
                    schema)
                .ConfigureAwait(continueOnCapturedContext: false)).IsCompatible;

        #endregion Compatibility

        #region Config

        public async Task<Compatibility> UpdateCompatibilityAsync(string subject, Compatibility compatibility)
            => (await RequestAsync<ServerConfig>(
                    string.IsNullOrEmpty(subject) ? "config" : $"config/{Uri.EscapeDataString(subject)}", HttpMethod.Put,
                    new ServerConfig(compatibility))
                .ConfigureAwait(continueOnCapturedContext: false)).CompatibilityLevel;
        public async Task<Compatibility> GetCompatibilityAsync(string subject)
            => (await RequestAsync<ServerConfig>(
                    string.IsNullOrEmpty(subject) ? "config" : $"config/{Uri.EscapeDataString(subject)}", HttpMethod.Get)
                .ConfigureAwait(continueOnCapturedContext: false)).CompatibilityLevel;


        #endregion Config

        #region Associations

        public async Task<List<Association>> GetAssociationsByResourceNameAsync(
            string resourceName,
            string resourceNamespace,
            string resourceType,
            List<string> associationTypes,
            string lifecycle,
            int offset,
            int limit)
        {
            var queryParams = new List<string>();
            
            if (resourceType != null)
            {
                queryParams.Add($"resourceType={Uri.EscapeDataString(resourceType)}");
            }
            
            if (associationTypes != null)
            {
                foreach (var associationType in associationTypes)
                {
                    queryParams.Add($"associationType={Uri.EscapeDataString(associationType)}");
                }
            }
            
            if (lifecycle != null)
            {
                queryParams.Add($"lifecycle={Uri.EscapeDataString(lifecycle)}");
            }
            
            if (offset > 0)
            {
                queryParams.Add($"offset={offset}");
            }
            
            if (limit >= 0)
            {
                queryParams.Add($"limit={limit}");
            }
            
            var queryString = queryParams.Count > 0 ? "?" + string.Join("&", queryParams) : "";
            var endpoint = $"associations/resources/{Uri.EscapeDataString(resourceNamespace)}/{Uri.EscapeDataString(resourceName)}{queryString}";
            
            return await RequestListOfAsync<Association>(endpoint, HttpMethod.Get)
                .ConfigureAwait(continueOnCapturedContext: false);
        }

        public async Task<AssociationResponse> CreateAssociationAsync(AssociationCreateOrUpdateRequest request)
        {
            return await RequestAsync<AssociationResponse>("associations", HttpMethod.Post, request)
                .ConfigureAwait(continueOnCapturedContext: false);
        }

        public async Task DeleteAssociationsAsync(
            string resourceId,
            string resourceType,
            List<string> associationTypes,
            bool cascadeLifecycle)
        {
            var queryParams = new List<string>();
            
            if (resourceType != null)
            {
                queryParams.Add($"resourceType={Uri.EscapeDataString(resourceType)}");
            }
            
            if (associationTypes != null)
            {
                foreach (var associationType in associationTypes)
                {
                    queryParams.Add($"associationType={Uri.EscapeDataString(associationType)}");
                }
            }
            
            queryParams.Add($"cascadeLifecycle={cascadeLifecycle.ToString().ToLower()}");
            
            var queryString = queryParams.Count > 0 ? "?" + string.Join("&", queryParams) : "";
            var endpoint = $"associations/resources/{Uri.EscapeDataString(resourceId)}{queryString}";
            
            await RequestVoidAsync(endpoint, HttpMethod.Delete)
                .ConfigureAwait(continueOnCapturedContext: false);
        }

        #endregion Associations

        public void Dispose()
        {
            Dispose(true);
            GC.SuppressFinalize(this);
        }

        protected virtual void Dispose(bool disposing)
        {
            if (disposing)
            {
                foreach (var client in this.clients)
                {
                    client.Dispose();
                }
            }
        }

        protected internal static IAuthenticationHeaderValueProvider AuthenticationHeaderValueProvider(
            IEnumerable<KeyValuePair<string, string>> config,
            IAuthenticationHeaderValueProvider authenticationHeaderValueProvider,
            int maxRetries, int retriesWaitMs, int retriesMaxWaitMs,
            IWebProxy proxy = null)
        {
            var basicAuthSource = config.FirstOrDefault(prop =>
                    prop.Key.ToLower() == SchemaRegistryConfig.PropertyNames.SchemaRegistryBasicAuthCredentialsSource)
                .Value ?? "";
            var basicAuthInfo = config.FirstOrDefault(prop =>
                prop.Key.ToLower() == SchemaRegistryConfig.PropertyNames.SchemaRegistryBasicAuthUserInfo).Value ?? "";

            string username = null;
            string password = null;

            if (basicAuthSource == "USER_INFO" || basicAuthSource == "")
            {
                if (basicAuthInfo != "")
                {
                    var userPass = basicAuthInfo.Split(new char[] { ':' }, 2);
                    if (userPass.Length != 2)
                    {
                        throw new ArgumentException(
                            $"Configuration property {SchemaRegistryConfig.PropertyNames.SchemaRegistryBasicAuthUserInfo} must be of the form 'username:password'.");
                    }

                    username = userPass[0];
                    password = userPass[1];
                    if (authenticationHeaderValueProvider != null)
                    {
                        throw new ArgumentException(
                            $"Invalid authentication header value provider configuration: Cannot specify both custom provider and username/password");
                    }
                    authenticationHeaderValueProvider = new BasicAuthenticationHeaderValueProvider(username, password);
                }
            }
            else if (basicAuthSource == "SASL_INHERIT")
            {
                if (basicAuthInfo != "")
                {
                    throw new ArgumentException(
                        $"{SchemaRegistryConfig.PropertyNames.SchemaRegistryBasicAuthCredentialsSource} set to 'SASL_INHERIT', but {SchemaRegistryConfig.PropertyNames.SchemaRegistryBasicAuthUserInfo} as also specified.");
                }

                var saslUsername = config.FirstOrDefault(prop => prop.Key == "sasl.username");
                var saslPassword = config.FirstOrDefault(prop => prop.Key == "sasl.password");
                if (saslUsername.Value == null)
                {
                    throw new ArgumentException(
                        $"{SchemaRegistryConfig.PropertyNames.SchemaRegistryBasicAuthCredentialsSource} set to 'SASL_INHERIT', but 'sasl.username' property not specified.");
                }

                if (saslPassword.Value == null)
                {
                    throw new ArgumentException(
                        $"{SchemaRegistryConfig.PropertyNames.SchemaRegistryBasicAuthCredentialsSource} set to 'SASL_INHERIT', but 'sasl.password' property not specified.");
                }

                username = saslUsername.Value;
                password = saslPassword.Value;
                if (authenticationHeaderValueProvider != null)
                {
                    throw new ArgumentException(
                        $"Invalid authentication header value provider configuration: Cannot specify both custom provider and username/password");
                }
                authenticationHeaderValueProvider = new BasicAuthenticationHeaderValueProvider(username, password);
            }
            else
            {
                throw new ArgumentException(
                    $"Invalid value '{basicAuthSource}' specified for property '{SchemaRegistryConfig.PropertyNames.SchemaRegistryBasicAuthCredentialsSource}'");
            }

            var bearerAuthSource = config.FirstOrDefault(prop =>
                prop.Key.ToLower() == SchemaRegistryConfig.PropertyNames.SchemaRegistryBearerAuthCredentialsSource).Value ?? "";

            if (bearerAuthSource != "" && basicAuthSource != "")
            {
                throw new ArgumentException(
                    $"Invalid authentication header value provider configuration: Cannot specify both basic and bearer authentication");
            }

            if (bearerAuthSource != "")
            {
                if (!bearerAuthenticationHeaderValueProviderBuilders.ContainsKey(bearerAuthSource))
                {
                    throw new ArgumentException(
                        $"Invalid value '{bearerAuthSource}' specified for property '{SchemaRegistryConfig.PropertyNames.SchemaRegistryBearerAuthCredentialsSource}'");
                }

                var bearerAuthenticationHeaderValueProviderBuilder =
                    bearerAuthenticationHeaderValueProviderBuilders[bearerAuthSource];
                authenticationHeaderValueProvider = bearerAuthenticationHeaderValueProviderBuilder(
                    authenticationHeaderValueProvider, config)
                    .Build(maxRetries, retriesWaitMs, retriesMaxWaitMs, proxy);
            }

            return authenticationHeaderValueProvider;
        }
    }
}
