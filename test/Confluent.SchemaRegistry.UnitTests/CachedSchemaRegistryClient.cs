// Copyright 2025 Confluent Inc.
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

using System;
using System.Collections.Concurrent;
using System.Net;
using System.Net.Http;
using System.Net.Http.Headers;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Xunit;

namespace Confluent.SchemaRegistry.UnitTests
{
    public class CachedSchemaRegistryClientTests
    {
        [Fact]
        public void NullConfig()
        {
            Assert.Throws<ArgumentNullException>(() => new CachedSchemaRegistryClient(null));
        }

        [Fact]
        public void NoUrls()
        {
            var config = new SchemaRegistryConfig();
            Assert.Throws<ArgumentException>(() => new CachedSchemaRegistryClient(config));
        }

        [Fact]
        public void BasicAuthWithUserInfo()
        {
            var config = new SchemaRegistryConfig 
            { 
                Url = "irrelevanthost:8081",
                BasicAuthCredentialsSource = AuthCredentialsSource.UserInfo,
                BasicAuthUserInfo = "username:password"
            };
            var client = new CachedSchemaRegistryClient(config);
            Assert.Null(client.AuthHeaderProvider);
        }

        [Fact]
        public void BasicAuthWithSaslInherit()
        {
            var config = new SchemaRegistryConfig 
            { 
                Url = "irrelevanthost:8081",
                BasicAuthCredentialsSource = AuthCredentialsSource.SaslInherit
            };
            config.Set("sasl.username", "sasluser");
            config.Set("sasl.password", "saslpass");
            var client = new CachedSchemaRegistryClient(config);
            Assert.Null(client.AuthHeaderProvider);
        }

        [Fact]
        public void BearerAuthWithStaticToken()
        {
            var config = new SchemaRegistryConfig 
            { 
                Url = "irrelevanthost:8081",
                BearerAuthCredentialsSource = BearerAuthCredentialsSource.StaticToken,
                BearerAuthToken = "test-token",
                BearerAuthLogicalCluster = "test-cluster",
                BearerAuthIdentityPoolId = "test-pool"
            };
            var client = new CachedSchemaRegistryClient(config);
            Assert.Null(client.AuthHeaderProvider);
        }

        [Fact]
        public void BearerAuthWithOAuthBearer()
        {
            var config = new SchemaRegistryConfig 
            { 
                Url = "irrelevanthost:8081",
                BearerAuthCredentialsSource = BearerAuthCredentialsSource.OAuthBearer,
                BearerAuthClientId = "test-client",
                BearerAuthClientSecret = "test-secret",
                BearerAuthScope = "test-scope",
                BearerAuthTokenEndpointUrl = "https://test.com/token",
                BearerAuthLogicalCluster = "test-cluster",
                BearerAuthIdentityPoolId = "test-pool"
            };
            var client = new CachedSchemaRegistryClient(config);
            Assert.Null(client.AuthHeaderProvider);
        }

        [Fact]
        public void BearerAuthWithOAuthBearerAzureIMDS()
        {
            // Override token url and specify query parameters
            var config = new SchemaRegistryConfig
            {
                Url = "irrelevanthost:8081",
                BearerAuthCredentialsSource = BearerAuthCredentialsSource.OAuthBearerAzureIMDS,
                BearerAuthTokenEndpointUrl = "https://test.com/token",
                BearerAuthTokenEndpointQuery = "resource=&client_id=&api-version=",
                BearerAuthLogicalCluster = "test-cluster",
                BearerAuthIdentityPoolId = "test-pool"
            };
            var client = new CachedSchemaRegistryClient(config);
            Assert.Null(client.AuthHeaderProvider);

            // Specify query parameters only, token url defaults to IMDS endpoint
            config = new SchemaRegistryConfig
            {
                Url = "irrelevanthost:8081",
                BearerAuthCredentialsSource = BearerAuthCredentialsSource.OAuthBearerAzureIMDS,
                BearerAuthTokenEndpointQuery = "resource=&client_id=&api-version=",
                BearerAuthLogicalCluster = "test-cluster",
                BearerAuthIdentityPoolId = "test-pool"
            };
            client = new CachedSchemaRegistryClient(config);
            Assert.Null(client.AuthHeaderProvider);

            // Specify query parameters together with a different token url
            config = new SchemaRegistryConfig
            {
                Url = "irrelevanthost:8081",
                BearerAuthCredentialsSource = BearerAuthCredentialsSource.OAuthBearerAzureIMDS,
                BearerAuthTokenEndpointQuery = "https://test.com/token?resource=&client_id=&api-version=",
                BearerAuthLogicalCluster = "test-cluster",
                BearerAuthIdentityPoolId = "test-pool"
            };
            client = new CachedSchemaRegistryClient(config);
            Assert.Null(client.AuthHeaderProvider);

            // Specify token URL override only, no query parameters
            config = new SchemaRegistryConfig
            {
                Url = "irrelevanthost:8081",
                BearerAuthCredentialsSource = BearerAuthCredentialsSource.OAuthBearerAzureIMDS,
                BearerAuthTokenEndpointUrl = "https://test.com/token?resource=foo&client_id=bar&api-version=2018-02-01",
                BearerAuthLogicalCluster = "test-cluster",
                BearerAuthIdentityPoolId = "test-pool"
            };
            client = new CachedSchemaRegistryClient(config);
            Assert.Null(client.AuthHeaderProvider);

            // Throws an `ArgumentException` when both `BearerAuthTokenEndpointUrl`
            // and `BearerAuthTokenEndpointQuery` are missing
            config = new SchemaRegistryConfig
            {
                Url = "irrelevanthost:8081",
                BearerAuthCredentialsSource = BearerAuthCredentialsSource.OAuthBearerAzureIMDS,
                BearerAuthLogicalCluster = "test-cluster",
                BearerAuthIdentityPoolId = "test-pool"
            };
            Assert.Throws<ArgumentException>(() => new CachedSchemaRegistryClient(config));

            // Throws an `ArgumentException` when `BearerAuthLogicalCluster` is missing
            config = new SchemaRegistryConfig
            {
                Url = "irrelevanthost:8081",
                BearerAuthCredentialsSource = BearerAuthCredentialsSource.OAuthBearerAzureIMDS,
                BearerAuthTokenEndpointQuery = "https://test.com/token?resource=&client_id=&api-version=",
                BearerAuthIdentityPoolId = "test-pool"
            };
            Assert.Throws<ArgumentException>(() => new CachedSchemaRegistryClient(config));

            // `BearerAuthIdentityPoolId` is optional (union of pools/SDS v3), so this succeeds
            config = new SchemaRegistryConfig
            {
                Url = "irrelevanthost:8081",
                BearerAuthCredentialsSource = BearerAuthCredentialsSource.OAuthBearerAzureIMDS,
                BearerAuthTokenEndpointQuery = "https://test.com/token?resource=&client_id=&api-version=",
                BearerAuthLogicalCluster = "test-cluster",
            };
            client = new CachedSchemaRegistryClient(config);
            Assert.Null(client.AuthHeaderProvider);
        }

        [Fact]
        public void CustomAuthProvider()
        {
            var config = new SchemaRegistryConfig { Url = "irrelevanthost:8081" };
            var customProvider = new TestBearerAuthProvider();
            var client = new CachedSchemaRegistryClient(config, customProvider);
            Assert.NotNull(client.AuthHeaderProvider);
            Assert.Same(customProvider, client.AuthHeaderProvider);
        }

        [Fact]
        public void InvalidBasicAuthConfig()
        {
            var config = new SchemaRegistryConfig 
            { 
                Url = "irrelevanthost:8081",
                BasicAuthCredentialsSource = AuthCredentialsSource.UserInfo,
                BasicAuthUserInfo = "invalid-format" // Missing password
            };
            Assert.Throws<ArgumentException>(() => new CachedSchemaRegistryClient(config));
        }

        [Fact]
        public void InvalidSaslInheritConfig()
        {
            var config = new SchemaRegistryConfig 
            { 
                Url = "irrelevanthost:8081",
                BasicAuthCredentialsSource = AuthCredentialsSource.SaslInherit,
                BasicAuthUserInfo = "username:password" // Should not specify BasicAuthUserInfo with SASL_INHERIT
            };
            Assert.Throws<ArgumentException>(() => new CachedSchemaRegistryClient(config));
        }

        [Fact]
        public void InvalidBearerAuthConfig()
        {
            var config = new SchemaRegistryConfig 
            { 
                Url = "irrelevanthost:8081",
                BearerAuthCredentialsSource = BearerAuthCredentialsSource.StaticToken,
                BearerAuthToken = "test-token" // Missing required LogicalCluster
            };
            Assert.Throws<ArgumentException>(() => new CachedSchemaRegistryClient(config));
        }

        [Fact]
        public void BearerAuthWithStaticTokenWithoutIdentityPool()
        {
            // IdentityPoolId is optional to support union of pools/SDS v3
            var config = new SchemaRegistryConfig 
            { 
                Url = "irrelevanthost:8081",
                BearerAuthCredentialsSource = BearerAuthCredentialsSource.StaticToken,
                BearerAuthToken = "test-token",
                BearerAuthLogicalCluster = "test-cluster"
                // Note: BearerAuthIdentityPoolId is intentionally not set
            };
            var client = new CachedSchemaRegistryClient(config);
            Assert.Null(client.AuthHeaderProvider);
        }

        [Fact]
        public void BearerAuthWithOAuthBearerWithoutIdentityPool()
        {
            var config = new SchemaRegistryConfig 
            { 
                Url = "irrelevanthost:8081",
                BearerAuthCredentialsSource = BearerAuthCredentialsSource.OAuthBearer,
                BearerAuthClientId = "test-client",
                BearerAuthClientSecret = "test-secret",
                BearerAuthScope = "test-scope",
                BearerAuthTokenEndpointUrl = "https://test.com/token",
                BearerAuthLogicalCluster = "test-cluster"
            };
            var client = new CachedSchemaRegistryClient(config);
            Assert.Null(client.AuthHeaderProvider);
        }

        [Fact]
        public void BearerAuthWithCommaSeparatedIdentityPools()
        {
            var config = new SchemaRegistryConfig 
            { 
                Url = "irrelevanthost:8081",
                BearerAuthCredentialsSource = BearerAuthCredentialsSource.StaticToken,
                BearerAuthToken = "test-token",
                BearerAuthLogicalCluster = "test-cluster",
                BearerAuthIdentityPoolId = "pool-1,pool-2,pool-3"
            };
            var client = new CachedSchemaRegistryClient(config);
            Assert.Null(client.AuthHeaderProvider);
        }

        [Fact]
        public void BearerAuthWithSetIdentityPoolIdsHelper()
        {
            var config = new SchemaRegistryConfig 
            { 
                Url = "irrelevanthost:8081",
                BearerAuthCredentialsSource = BearerAuthCredentialsSource.StaticToken,
                BearerAuthToken = "test-token",
                BearerAuthLogicalCluster = "test-cluster"
            };
            config.SetBearerAuthIdentityPoolIds(new[] { "pool-1", "pool-2", "pool-3" });
            Assert.Equal("pool-1,pool-2,pool-3", config.BearerAuthIdentityPoolId);
            
            var client = new CachedSchemaRegistryClient(config);
            Assert.Null(client.AuthHeaderProvider);
        }

        [Fact]
        public void SetBearerAuthIdentityPoolIds_SinglePool()
        {
            var config = new SchemaRegistryConfig { Url = "irrelevanthost:8081" };
            config.SetBearerAuthIdentityPoolIds(new[] { "pool-1" });
            Assert.Equal("pool-1", config.BearerAuthIdentityPoolId);
        }

        [Fact]
        public void SetBearerAuthIdentityPoolIds_NullClearsValue()
        {
            var config = new SchemaRegistryConfig 
            { 
                Url = "irrelevanthost:8081",
                BearerAuthIdentityPoolId = "existing-pool"
            };
            config.SetBearerAuthIdentityPoolIds(null);
            Assert.Equal("", config.BearerAuthIdentityPoolId);
        }

        [Fact]
        public void SetBearerAuthIdentityPoolIds_EmptyList()
        {
            var config = new SchemaRegistryConfig { Url = "irrelevanthost:8081" };
            config.SetBearerAuthIdentityPoolIds(new string[] { });
            Assert.Equal("", config.BearerAuthIdentityPoolId);
        }

        [Fact]
        public void InvalidOAuthBearerConfig()
        {
            var config = new SchemaRegistryConfig 
            { 
                Url = "irrelevanthost:8081",
                BearerAuthCredentialsSource = BearerAuthCredentialsSource.OAuthBearer,
                BearerAuthClientId = "test-client" // Missing required fields
            };
            Assert.Throws<ArgumentException>(() => new CachedSchemaRegistryClient(config));
        }

        [Fact]
        public void ConflictingAuthConfigs()
        {
            var config = new SchemaRegistryConfig 
            { 
                Url = "irrelevanthost:8081",
                BasicAuthCredentialsSource = AuthCredentialsSource.UserInfo,
                BasicAuthUserInfo = "username:password",
                BearerAuthCredentialsSource = BearerAuthCredentialsSource.StaticToken,
                BearerAuthToken = "test-token",
                BearerAuthLogicalCluster = "test-cluster",
                BearerAuthIdentityPoolId = "test-pool"
            };
            Assert.Throws<ArgumentException>(() => new CachedSchemaRegistryClient(config));
        }

        private class TestBearerAuthProvider : IAuthenticationBearerHeaderValueProvider
        {
            public string GetBearerToken() => "test-token";
            public AuthenticationHeaderValue GetAuthenticationHeader() => new AuthenticationHeaderValue("Bearer", "test-token");
            public string GetLogicalCluster() => "test-cluster";
            public string GetIdentityPool() => "test-pool";
            public bool NeedsInitOrRefresh() => false;
            public Task InitOrRefreshAsync() => Task.CompletedTask;
        }

        [Fact]
        public void OAuthBearerProxyIsPassedToTokenHttpClient()
        {
            var proxy = new WebProxy("http://proxy.example.com:8080");
            var config = new SchemaRegistryConfig
            {
                Url = "irrelevanthost:8081",
                BearerAuthCredentialsSource = BearerAuthCredentialsSource.OAuthBearer,
                BearerAuthClientId = "test-client",
                BearerAuthClientSecret = "test-secret",
                BearerAuthScope = "test-scope",
                BearerAuthTokenEndpointUrl = "https://test.com/token",
                BearerAuthLogicalCluster = "test-cluster",
                BearerAuthIdentityPoolId = "test-pool"
            };
            var client = new CachedSchemaRegistryClient(config, null, proxy);
            Assert.Same(proxy, client.Proxy);

            var tokenHttpClientProxy = GetTokenHttpClientProxy(client);
            Assert.Same(proxy, tokenHttpClientProxy);
        }

        [Fact]
        public void AzureIMDSProxyIsPassedToTokenHttpClient()
        {
            var proxy = new WebProxy("http://proxy.example.com:8080");
            var config = new SchemaRegistryConfig
            {
                Url = "irrelevanthost:8081",
                BearerAuthCredentialsSource = BearerAuthCredentialsSource.OAuthBearerAzureIMDS,
                BearerAuthTokenEndpointUrl = "https://test.com/token",
                BearerAuthLogicalCluster = "test-cluster",
                BearerAuthIdentityPoolId = "test-pool"
            };
            var client = new CachedSchemaRegistryClient(config, null, proxy);
            Assert.Same(proxy, client.Proxy);

            var tokenHttpClientProxy = GetTokenHttpClientProxy(client);
            Assert.Same(proxy, tokenHttpClientProxy);
        }

        [Fact]
        public void OAuthBearerNoProxyDoesNotSetProxy()
        {
            var config = new SchemaRegistryConfig
            {
                Url = "irrelevanthost:8081",
                BearerAuthCredentialsSource = BearerAuthCredentialsSource.OAuthBearer,
                BearerAuthClientId = "test-client",
                BearerAuthClientSecret = "test-secret",
                BearerAuthScope = "test-scope",
                BearerAuthTokenEndpointUrl = "https://test.com/token",
                BearerAuthLogicalCluster = "test-cluster",
                BearerAuthIdentityPoolId = "test-pool"
            };
            var client = new CachedSchemaRegistryClient(config);
            Assert.Null(client.Proxy);
        }

        [Fact]
        public void StaticTokenWithProxyConstructsSuccessfully()
        {
            var proxy = new WebProxy("http://proxy.example.com:8080");
            var config = new SchemaRegistryConfig
            {
                Url = "irrelevanthost:8081",
                BearerAuthCredentialsSource = BearerAuthCredentialsSource.StaticToken,
                BearerAuthToken = "test-token",
                BearerAuthLogicalCluster = "test-cluster",
                BearerAuthIdentityPoolId = "test-pool"
            };
            var client = new CachedSchemaRegistryClient(config, null, proxy);
            Assert.Same(proxy, client.Proxy);
        }

        [Fact]
        public void CustomAuthWithProxyConstructsSuccessfully()
        {
            var proxy = new WebProxy("http://proxy.example.com:8080");
            var config = new SchemaRegistryConfig
            {
                Url = "irrelevanthost:8081",
                BearerAuthCredentialsSource = BearerAuthCredentialsSource.Custom
            };
            var customProvider = new TestBearerAuthProvider();
            var client = new CachedSchemaRegistryClient(config, customProvider, proxy);
            Assert.Same(proxy, client.Proxy);
            Assert.Same(customProvider, client.AuthHeaderProvider);
        }

        /// <summary>
        /// Uses reflection to traverse the internal object graph and extract the IWebProxy
        /// from the HttpClientHandler used by the bearer token provider's HttpClient.
        /// Path: CachedSchemaRegistryClient.restService -> RestService.authenticationHeaderValueProvider
        ///   -> BearerAuthenticationHeaderValueProvider.httpClient -> HttpMessageInvoker._handler -> HttpClientHandler.Proxy
        /// </summary>
        private static IWebProxy GetTokenHttpClientProxy(CachedSchemaRegistryClient client)
        {
            var restService = GetPrivateField(client, "restService",
                "CachedSchemaRegistryClient.restService not found — field may have been renamed");
            var authProvider = GetPrivateField(restService, "authenticationHeaderValueProvider",
                "RestService.authenticationHeaderValueProvider not found — field may have been renamed");
            var httpClient = GetPrivateField(authProvider, "httpClient",
                $"{authProvider.GetType().Name}.httpClient not found — field may have been renamed");
            var handler = GetPrivateField(httpClient, "_handler",
                "HttpMessageInvoker._handler not found — internal .NET runtime field may have changed",
                typeof(HttpMessageInvoker));
            Assert.IsType<HttpClientHandler>(handler);
            return ((HttpClientHandler)handler).Proxy;
        }

        private static object GetPrivateField(object obj, string fieldName, string errorMessage, Type declaringType = null)
        {
            var type = declaringType ?? obj.GetType();
            var field = type.GetField(fieldName, BindingFlags.NonPublic | BindingFlags.Instance);
            Assert.True(field != null, errorMessage);
            var value = field.GetValue(obj);
            Assert.True(value != null, $"{errorMessage} (field exists but value is null)");
            return value;
        }

        [Fact]
        [Obsolete]
        public void InvalidSubjectNameStrategy()
        {
            var config = new SchemaRegistryConfig { Url = "irrelevanthost:8081" };
            config.Set(SchemaRegistryConfig.PropertyNames.SchemaRegistryKeySubjectNameStrategy, "bad_value");
            Assert.Throws<ArgumentException>(() => new CachedSchemaRegistryClient(config));
        }

        [Fact]
        [Obsolete]
        public void ConstructKeySubjectName_Topic1()
        {
            var config = new SchemaRegistryConfig { Url = "irrelevanthost:8081" };
            var src = new CachedSchemaRegistryClient(config);
            Assert.Equal("mytopic-key", src.ConstructKeySubjectName("mytopic", "myschemaname"));
        }

        [Fact]
        [Obsolete]
        public void ConstructKeySubjectName_Topic2()
        {
            var config = new SchemaRegistryConfig
            {
                Url = "irrelevanthost:8081",
                KeySubjectNameStrategy = SubjectNameStrategy.Topic
            };
            var src = new CachedSchemaRegistryClient(config);
            Assert.Equal("mytopic-key", src.ConstructKeySubjectName("mytopic", "myschemaname"));
        }

        [Fact]
        [Obsolete]
        public void ConstructKeySubjectName_Record()
        {
            var config = new SchemaRegistryConfig
            {
                Url = "irrelevanthost:8081",
                KeySubjectNameStrategy = SubjectNameStrategy.Record
            };
            var src = new CachedSchemaRegistryClient(config);
            Assert.Equal("myschemaname", src.ConstructKeySubjectName("mytopic", "myschemaname"));
        }

        [Fact]
        [Obsolete]
        public void ConstructKeySubjectName_TopicRecord()
        {
            var config = new SchemaRegistryConfig
            {
                Url = "irrelevanthost:8081",
                KeySubjectNameStrategy = SubjectNameStrategy.TopicRecord
            };
            var src = new CachedSchemaRegistryClient(config);
            Assert.Equal("mytopic-myschemaname", src.ConstructKeySubjectName("mytopic", "myschemaname"));
        }

        [Fact]
        [Obsolete]
        public void ConstructValueSubjectName_Topic1()
        {
            var config = new SchemaRegistryConfig { Url = "irrelevanthost:8081" };
            var src = new CachedSchemaRegistryClient(config);
            Assert.Equal("mytopic-value", src.ConstructValueSubjectName("mytopic", "myschemaname"));
        }

        [Fact]
        [Obsolete]
        public void ConstructValueSubjectName_Topic2()
        {
            var config = new SchemaRegistryConfig
            {
                Url = "irrelevanthost:8081",
                ValueSubjectNameStrategy = SubjectNameStrategy.Topic
            };
            var src = new CachedSchemaRegistryClient(config);
            Assert.Equal("mytopic-value", src.ConstructValueSubjectName("mytopic", "myschemaname"));
        }

        [Fact]
        [Obsolete]
        public void ConstructValueSubjectName_Record()
        {
            var config = new SchemaRegistryConfig
            {
                Url = "irrelevanthost:8081",
                ValueSubjectNameStrategy = SubjectNameStrategy.Record
            };
            var src = new CachedSchemaRegistryClient(config);
            Assert.Equal("myschemaname", src.ConstructValueSubjectName("mytopic", "myschemaname"));
        }

        [Fact]
        [Obsolete]
        public void ConstructValueSubjectName_TopicRecord()
        {
            var config = new SchemaRegistryConfig
            {
                Url = "irrelevanthost:8081",
                ValueSubjectNameStrategy = SubjectNameStrategy.TopicRecord
            };
            var src = new CachedSchemaRegistryClient(config);
            Assert.Equal("mytopic-myschemaname", src.ConstructValueSubjectName("mytopic", "myschemaname"));
        }

        [Fact]
        public async Task FailedRequest_LeavesNoUnobservedTaskException()
        {
            // A failed request also faults the task cached for concurrent callers of the
            // same key. When there are none, nothing awaits that task, and the runtime
            // raises its exception as TaskScheduler.UnobservedTaskException once the task
            // is finalized: applications that report those get an error for every failed
            // request, although the caller awaited it and handled the exception.
            const string marker = "Schema 4 not found (unobserved task exception test)";
            var unobserved = new ConcurrentQueue<Exception>();
            EventHandler<UnobservedTaskExceptionEventArgs> collect = (_, e) =>
            {
                foreach (var inner in e.Exception.InnerExceptions)
                {
                    unobserved.Enqueue(inner);
                }
            };

            TaskScheduler.UnobservedTaskException += collect;
            try
            {
                using (var server = new RestServiceTests.StubHttpServer(
                           HttpStatusCode.NotFound,
                           "{\"error_code\":40403,\"message\":\"" + marker + "\"}"))
                {
                    await GetMissingSchemaAsync(server.Url);
                }

                // Collected after a delay: until the thread that completed the request
                // unwinds, its frames still reach the cached task.
                for (var i = 0; i < 3; i++)
                {
                    await Task.Delay(100, TestContext.Current.CancellationToken);
                    GC.Collect();
                    GC.WaitForPendingFinalizers();
                }

                Assert.DoesNotContain(unobserved, e => e.Message.Contains(marker));
            }
            finally
            {
                TaskScheduler.UnobservedTaskException -= collect;
            }
        }

        // In a method of its own, so that nothing the test still holds reaches the client
        // or its tasks when the test collects them.
        [MethodImpl(MethodImplOptions.NoInlining)]
        private static async Task GetMissingSchemaAsync(string url)
        {
            using (var client = new CachedSchemaRegistryClient(new SchemaRegistryConfig { Url = url }))
            {
                var ex = await Assert.ThrowsAsync<SchemaRegistryException>(() => client.GetSchemaAsync(4));
                Assert.Equal(40403, ex.ErrorCode);
            }
        }

        private sealed class CountingHandler : System.Net.Http.HttpMessageHandler
        {
            private readonly Func<int, Task<System.Net.Http.HttpResponseMessage>> onSend;
            public int CallCount;

            public CountingHandler(Func<int, Task<System.Net.Http.HttpResponseMessage>> onSend = null)
            {
                this.onSend = onSend;
            }

            protected override Task<System.Net.Http.HttpResponseMessage> SendAsync(
                System.Net.Http.HttpRequestMessage request, System.Threading.CancellationToken cancellationToken)
            {
                var count = System.Threading.Interlocked.Increment(ref CallCount);
                if (onSend != null)
                {
                    return onSend(count);
                }

                return Task.FromResult(new System.Net.Http.HttpResponseMessage(System.Net.HttpStatusCode.OK)
                {
                    Content = new System.Net.Http.StringContent(
                        "{\"subject\":\"orders-value\",\"version\":1,\"id\":42,\"schema\":\"\\\"string\\\"\"}",
                        System.Text.Encoding.UTF8,
                        "application/json")
                });
            }
        }

        private static CachedSchemaRegistryClient CreateClientWithHandler(System.Net.Http.HttpMessageHandler handler)
        {
            var client = new CachedSchemaRegistryClient(new SchemaRegistryConfig { Url = "http://localhost:8081" });
            var restField = typeof(CachedSchemaRegistryClient).GetField("restService", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic);
            var rest = (RestService)restField.GetValue(client);
            var clientsField = typeof(RestService).GetField("clients", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic);
            var oldClients = (System.Collections.Generic.List<System.Net.Http.HttpClient>)clientsField.GetValue(rest);
            foreach (var oldClient in oldClients)
            {
                oldClient.Dispose();
            }
            clientsField.SetValue(rest, new System.Collections.Generic.List<System.Net.Http.HttpClient>
            {
                new System.Net.Http.HttpClient(handler, disposeHandler: false) { BaseAddress = new Uri("http://localhost:8081/") }
            });
            return client;
        }

        [Fact]
        public async Task GetLatestWithMetadataAsync_HitsCacheForStructurallyEqualDictionaries()
        {
            using var handler = new CountingHandler();
            using var client = CreateClientWithHandler(handler);

            var s1 = await client.GetLatestWithMetadataAsync(
                "orders-value",
                new System.Collections.Generic.Dictionary<string, string> { ["env"] = "prod", ["tier"] = "gold" },
                ignoreDeletedSchemas: true);
            var s2 = await client.GetLatestWithMetadataAsync(
                "orders-value",
                new System.Collections.Generic.Dictionary<string, string> { ["tier"] = "gold", ["env"] = "prod" },
                ignoreDeletedSchemas: true);

            Assert.Equal(42, s1.Id);
            Assert.Equal(42, s2.Id);
            Assert.Equal(1, handler.CallCount);
        }

        [Fact]
        public async Task GetLatestWithMetadataAsync_DoesNotCollideWithCaseInsensitiveLookupDictionary()
        {
            using var handler = new CountingHandler(count => Task.FromResult(new System.Net.Http.HttpResponseMessage(System.Net.HttpStatusCode.OK)
            {
                Content = new System.Net.Http.StringContent(
                    "{\"subject\":\"orders-value\",\"version\":1,\"id\":" + (40 + count) + ",\"schema\":\"\\\"string\\\"\"}",
                    System.Text.Encoding.UTF8,
                    "application/json")
            }));
            using var client = CreateClientWithHandler(handler);

            var s1 = await client.GetLatestWithMetadataAsync(
                "orders-value",
                new System.Collections.Generic.Dictionary<string, string> { ["a"] = "A", ["A"] = "A" },
                ignoreDeletedSchemas: true);
            var s2 = await client.GetLatestWithMetadataAsync(
                "orders-value",
                new System.Collections.Generic.Dictionary<string, string>(StringComparer.OrdinalIgnoreCase) { ["a"] = "A", ["z"] = "z" },
                ignoreDeletedSchemas: true);

            Assert.Equal(41, s1.Id);
            Assert.Equal(42, s2.Id);
            Assert.Equal(2, handler.CallCount);
        }

        [Fact]
        public async Task GetLatestWithMetadataAsync_SnapshotsMetadataBeforeRestRequest()
        {
            var entered = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            var release = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            using var handler = new CountingHandler(async count =>
            {
                if (count == 1)
                {
                    entered.TrySetResult(true);
                    await release.Task.ConfigureAwait(false);
                }
                return new System.Net.Http.HttpResponseMessage(System.Net.HttpStatusCode.OK)
                {
                    Content = new System.Net.Http.StringContent(
                        "{\"subject\":\"orders-value\",\"version\":1,\"id\":" + (100 + count) + ",\"schema\":\"\\\"string\\\"\"}",
                        System.Text.Encoding.UTF8,
                        "application/json")
                };
            });
            using var client = CreateClientWithHandler(handler);

            var metadata = new System.Collections.Generic.Dictionary<string, string> { ["env"] = "prod" };
            var firstCall = client.GetLatestWithMetadataAsync("orders-value", metadata, ignoreDeletedSchemas: true);
            await entered.Task;

            // Mutate caller's dictionary while REST call is in flight.
            metadata["env"] = "dev";
            release.TrySetResult(true);

            var sProd = await firstCall;
            var sDev = await client.GetLatestWithMetadataAsync(
                "orders-value",
                new System.Collections.Generic.Dictionary<string, string> { ["env"] = "dev" },
                ignoreDeletedSchemas: true);

            Assert.Equal(101, sProd.Id);
            Assert.Equal(102, sDev.Id);
            Assert.Equal(2, handler.CallCount);
        }
    }
}
