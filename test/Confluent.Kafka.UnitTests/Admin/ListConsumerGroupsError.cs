// Copyright 2026 Confluent Inc.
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
using System.Threading.Tasks;
using Confluent.Kafka.Admin;
using Xunit;

namespace Confluent.Kafka.UnitTests
{
    public class ListConsumerGroupsErrorTests
    {
        /// <summary>
        ///     The per-broker errors of a ListConsumerGroups result belong to
        ///     the native result and are freed with it. Freeing them a second
        ///     time aborts the process (glibc: "double free detected"), so a
        ///     regression kills the test run instead of failing a test.
        /// </summary>
        [Fact]
        public async Task ErrorsAreNotFreedTwice()
        {
            using (var adminClient = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = "localhost:666" }).Build())
            {
                for (var i = 0; i < 3; i++)
                {
                    var exception = await Assert.ThrowsAsync<ListConsumerGroupsException>(() =>
                        adminClient.ListConsumerGroupsAsync(
                            new ListConsumerGroupsOptions { RequestTimeout = TimeSpan.FromMilliseconds(500) }));

                    Assert.NotEmpty(exception.Results.Errors);
                    Assert.All(exception.Results.Errors, e => Assert.True(e.IsError));
                }
            }
        }
    }
}
