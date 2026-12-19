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

using System.Collections;
using System.Reflection;
using System.Threading.Tasks;
using Avro;
using Avro.Generic;
using Confluent.Kafka;
using Confluent.Kafka.Examples.AvroSpecific;
using Xunit;


namespace Confluent.SchemaRegistry.Serdes.UnitTests
{
    public class AvroDatumReaderCacheTests : BaseSerializeDeserializeTests
    {
        // The datum reader cache is keyed on schema references, so it only works
        // if every message with the same writer schema yields the same instance.
        [Fact]
        public async Task SpecificDeserializerReusesDatumReader()
        {
            var user = new User { name = "awesome", favorite_color = "blue", favorite_number = 100 };

            var count = await CachedDatumReadersAfterRepeatedReads(user);

            Assert.Equal(1, count);
        }

        [Fact]
        public async Task GenericDeserializerReusesDatumReader()
        {
            var schema = (RecordSchema) Avro.Schema.Parse(
                @"{""type"":""record"",""name"":""Item"",""fields"":[{""name"":""id"",""type"":""int""}]}");
            var record = new GenericRecord(schema);
            record.Add("id", 1);

            var count = await CachedDatumReadersAfterRepeatedReads(record);

            Assert.Equal(1, count);
        }

        private async Task<int> CachedDatumReadersAfterRepeatedReads<T>(T value)
        {
            var context = new SerializationContext(MessageComponentType.Value, testTopic);
            var serializer = new AvroSerializer<T>(schemaRegistryClient);
            var deserializer = new AvroDeserializer<T>(schemaRegistryClient);
            var bytes = await serializer.SerializeAsync(value, context);

            for (var i = 0; i < 3; i++)
            {
                await deserializer.DeserializeAsync(bytes, false, context);
            }

            var impl = PrivateField(deserializer, "deserializerImpl");
            return ((IDictionary) PrivateField(impl, "datumReaderBySchema")).Count;
        }

        private static object PrivateField(object target, string name)
            => target.GetType()
                .GetField(name, BindingFlags.Instance | BindingFlags.NonPublic)
                .GetValue(target);
    }
}
