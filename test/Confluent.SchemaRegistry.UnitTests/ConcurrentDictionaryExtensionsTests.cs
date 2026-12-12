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
using System.Collections.Concurrent;
using System.Reflection;
using System.Threading.Tasks;
using Xunit;

namespace Confluent.SchemaRegistry.UnitTests
{
    public class ConcurrentDictionaryExtensionsTests
    {
        [Fact]
        public async Task GetOrAddAsync_FailingEntry_DoesNotEvictNewerReplacementEntry()
        {
            var extType = typeof(CachedSchemaRegistryClient).Assembly
                .GetType("Confluent.Shared.CollectionUtils.ConcurrentDictionaryExtensions");
            var method = extType
                .GetMethod("GetOrAddAsync", BindingFlags.Public | BindingFlags.Static)
                .MakeGenericMethod(typeof(string), typeof(string));

            Task<string> GetOrAdd(ConcurrentDictionary<string, Task<string>> d, string k, Func<string, Task<string>> f)
                => (Task<string>)method.Invoke(null, new object[] { d, k, f });

            var dict = new ConcurrentDictionary<string, Task<string>>();
            var factoryStarted = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseFailure = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);

            var failingCall = GetOrAdd(dict, "k1", async _ =>
            {
                factoryStarted.TrySetResult(true);
                await releaseFailure.Task;
                throw new InvalidOperationException("transient failure");
            });

            await factoryStarted.Task;

            // Simulate cache invalidation followed by a healthy replacement while the old factory is still in flight.
            dict.Clear();
            var healthyValue = await GetOrAdd(dict, "k1", _ => Task.FromResult("healthy"));
            Assert.Equal("healthy", healthyValue);

            releaseFailure.SetResult(true);
            await Assert.ThrowsAsync<InvalidOperationException>(() => failingCall);

            Assert.True(dict.TryGetValue("k1", out var surviving));
            Assert.Equal("healthy", await surviving);
        }
    }
}
