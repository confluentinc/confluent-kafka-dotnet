// Copyright 2024 Confluent Inc.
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
using System.Collections.Generic;
using System.Net;
using System.Net.Http;
using System.Reflection;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Confluent.SchemaRegistry.Encryption;
using Xunit;

namespace Confluent.SchemaRegistry.UnitTests.Encryption
{
    public class CachedDekRegistryClientTests
    {
        private sealed class GatedHandler : HttpMessageHandler
        {
            private readonly TaskCompletionSource<bool> requestStarted;
            private readonly TaskCompletionSource<bool> releaseResponse;

            public GatedHandler(TaskCompletionSource<bool> requestStarted, TaskCompletionSource<bool> releaseResponse)
            {
                this.requestStarted = requestStarted;
                this.releaseResponse = releaseResponse;
            }

            protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
            {
                requestStarted.TrySetResult(true);
                await releaseResponse.Task.ConfigureAwait(false);
                return new HttpResponseMessage(HttpStatusCode.OK)
                {
                    Content = new StringContent(
                        "{\"name\":\"kek1\",\"kmsType\":\"local-kms\",\"kmsKeyId\":\"k1\",\"shared\":false}",
                        Encoding.UTF8,
                        "application/json")
                };
            }
        }

        [Fact]
        public async Task Dispose_WhileGetKekAsyncIsInFlight_DoesNotThrowObjectDisposedExceptionOnMutexRelease()
        {
            var requestStarted = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseResponse = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            using var handler = new GatedHandler(requestStarted, releaseResponse);

            var client = new CachedDekRegistryClient(new SchemaRegistryConfig { Url = "http://localhost:8081" });
            var restField = typeof(CachedDekRegistryClient).GetField("restService", BindingFlags.Instance | BindingFlags.NonPublic);
            var rest = (RestService)restField.GetValue(client);
            var clientsField = typeof(RestService).GetField("clients", BindingFlags.Instance | BindingFlags.NonPublic);
            var oldClients = (List<HttpClient>)clientsField.GetValue(rest);
            foreach (var oldClient in oldClients)
            {
                oldClient.Dispose();
            }
            using var injectedClient = new HttpClient(handler, disposeHandler: false)
            {
                BaseAddress = new Uri("http://localhost:8081/")
            };
            clientsField.SetValue(rest, new List<HttpClient> { injectedClient });

            var inFlight = client.GetKekAsync("kek1", ignoreDeletedKeks: false);
            await requestStarted.Task;

            // Detach the injected HttpClient before disposing so HttpClient.Dispose() does not
            // cancel the in-flight response across TFMs, isolating cacheMutex disposal behavior.
            clientsField.SetValue(rest, new List<HttpClient>());

            // Dispose while GetKekAsync holds cacheMutex across the in-flight HTTP call.
            client.Dispose();
            releaseResponse.SetResult(true);

            var kek = await inFlight;
            Assert.Equal("kek1", kek.Name);
        }
    }
}
