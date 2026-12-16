// Copyright 2018 Confluent Inc.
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

// Disable obsolete warnings. ConstructValueSubjectName is still used a an internal implementation detail.
#pragma warning disable CS0618

using Xunit;
using System.Threading.Tasks;
using System.Collections.Generic;
using Avro.Specific;
using Confluent.Kafka;
using Confluent.Kafka.Examples.AvroSpecific;
using System;
using System.Collections;
using System.IO;
using System.Linq;
using Avro;
using Avro.Generic;
using Avro.IO;
using Confluent.SchemaRegistry.Encryption;
using Confluent.SchemaRegistry.Rules;


namespace Confluent.SchemaRegistry.Serdes.UnitTests
{
    public class SerializeDeserializeTests : BaseSerializeDeserializeTests
    {
        public string schema1 = @"
{
        ""type"": ""record"",
        ""name"": ""test"",
        ""fields"": [
            {""name"": ""refField"", ""type"": ""test2""}
        ]
    }
";

        public string schema2 = @"
{
        ""type"": ""record"",
        ""name"": ""test2"",
        ""fields"": [
            {""name"": ""intField"", ""type"": ""int""},
            {""name"": ""doubleField"", ""type"": ""double""},
            {""name"": ""stringField"", ""type"": ""string""},
            {""name"": ""booleanField"", ""type"": ""boolean""},
            {""name"": ""bytesField"", ""type"": ""bytes""}
        ]
    }
";

        public SerializeDeserializeTests() : base()
        {
        }

        [Fact]
        public async Task IntSerDe()
        {
            var avroSerializer = new AvroSerializer<int>(schemaRegistryClient);
            var avroDeserializer = new AvroDeserializer<int>(schemaRegistryClient);
            byte[] bytes;
            bytes = await avroSerializer.SerializeAsync(1234, new SerializationContext(MessageComponentType.Value, testTopic));
            Assert.Equal(1234, await avroDeserializer.DeserializeAsync(bytes, false, new SerializationContext(MessageComponentType.Value, testTopic)));
        }

        [Fact]
        public async Task LongSerDe()
        {
            var avroSerializer = new AvroSerializer<long>(schemaRegistryClient);
            var avroDeserializer = new AvroDeserializer<long>(schemaRegistryClient);
            byte[] bytes;
            bytes = await avroSerializer.SerializeAsync(123, new SerializationContext(MessageComponentType.Value, testTopic));
            Assert.Equal(123, await avroDeserializer.DeserializeAsync(bytes, false, new SerializationContext(MessageComponentType.Value, testTopic)));
        }

        [Fact]
        public async Task BoolSerDe()
        {
            var avroSerializer = new AvroSerializer<bool>(schemaRegistryClient);
            var avroDeserializer = new AvroDeserializer<bool>(schemaRegistryClient);
            byte[] bytes;
            bytes = await avroSerializer.SerializeAsync(true, new SerializationContext(MessageComponentType.Value, testTopic));
            Assert.True(await avroDeserializer.DeserializeAsync(bytes, false, new SerializationContext(MessageComponentType.Value, testTopic)));
        }

        [Fact]
        public async Task StringSerDe()
        {
            var avroSerializer = new AvroSerializer<string>(schemaRegistryClient);
            var avroDeserializer = new AvroDeserializer<string>(schemaRegistryClient);
            byte[] bytes;
            bytes = await avroSerializer.SerializeAsync("abc", new SerializationContext(MessageComponentType.Value, testTopic));
            Assert.Equal("abc", await avroDeserializer.DeserializeAsync(bytes, false, new SerializationContext(MessageComponentType.Value, testTopic)));
        }

        [Fact]
        public async Task DoubleSerDe()
        {
            var avroSerializer = new AvroSerializer<double>(schemaRegistryClient);
            var avroDeserializer = new AvroDeserializer<double>(schemaRegistryClient);
            byte[] bytes;
            bytes = await avroSerializer.SerializeAsync(123d, new SerializationContext(MessageComponentType.Value, testTopic));
            Assert.Equal(123d, await avroDeserializer.DeserializeAsync(bytes, false, new SerializationContext(MessageComponentType.Value, testTopic)));
        }

        [Fact]
        public async Task FloatSerDe()
        {
            var avroSerializer = new AvroSerializer<float>(schemaRegistryClient);
            var avroDeserializer = new AvroDeserializer<float>(schemaRegistryClient);
            byte[] bytes;
            bytes = await avroSerializer.SerializeAsync(123f, new SerializationContext(MessageComponentType.Value, testTopic));
            Assert.Equal(123f, await avroDeserializer.DeserializeAsync(bytes, false, new SerializationContext(MessageComponentType.Value, testTopic)));
        }

        [Fact]
        public async Task BytesSerDe()
        {
            var avroSerializer = new AvroSerializer<byte[]>(schemaRegistryClient);
            var avroDeserializer = new AvroDeserializer<byte[]>(schemaRegistryClient);
            byte[] bytes;
            bytes = await avroSerializer.SerializeAsync(new byte[] { 2, 3, 4 }, new SerializationContext(MessageComponentType.Value, testTopic));
            Assert.Equal(new byte[] { 0, 0, 0, 0, 1, 2, 3, 4 }, bytes);
            Assert.Equal(new byte[] { 2, 3, 4 }, await avroDeserializer.DeserializeAsync(bytes, false, new SerializationContext(MessageComponentType.Value, testTopic)));
        }

        [Fact]
        public async Task NullSerDe()
        {
            var avroSerializer = new AvroSerializer<Null>(schemaRegistryClient);
            var avroDeserializer = new AvroDeserializer<Null>(schemaRegistryClient);
            byte[] bytes;
            bytes = await avroSerializer.SerializeAsync(null, new SerializationContext(MessageComponentType.Value, testTopic));
            Assert.Null(await avroDeserializer.DeserializeAsync(bytes, false, new SerializationContext(MessageComponentType.Value, testTopic)));
        }

        [Fact]
        public async Task ISpecificRecord()
        {
            var serializer = new AvroSerializer<User>(schemaRegistryClient);
            var deserializer = new AvroDeserializer<User>(schemaRegistryClient);

            var user = new User
            {
                favorite_color = "blue",
                favorite_number = 100,
                name = "awesome"
            };

            var bytes = await serializer.SerializeAsync(user, new SerializationContext(MessageComponentType.Value, testTopic));
            var result = await deserializer.DeserializeAsync(bytes, false, new SerializationContext(MessageComponentType.Value, testTopic));

            Assert.Equal(user.name, result.name);
            Assert.Equal(user.favorite_color, result.favorite_color);
            Assert.Equal(user.favorite_number, result.favorite_number);

            // serialize second object
            user = new User
            {
                favorite_color = "red",
                favorite_number = 100,
                name = "awesome"
            };

            bytes = await serializer.SerializeAsync(user, new SerializationContext(MessageComponentType.Value, testTopic));
            result = await deserializer.DeserializeAsync(bytes, false, new SerializationContext(MessageComponentType.Value, testTopic));

            Assert.Equal(user.name, result.name);
            Assert.Equal(user.favorite_color, result.favorite_color);
            Assert.Equal(user.favorite_number, result.favorite_number);
        }

        [Fact]
        public async Task ISpecificRecordUseSchemaId()
        {
            var schemaStr = User._SCHEMA.ToString();
            var schema = new RegisteredSchema("topic-value", 1, 1, schemaStr, SchemaType.Avro, null);
            store[schemaStr] = 1;
            subjectStore["topic-value"] = new List<RegisteredSchema> { schema };
            var config = new AvroSerializerConfig
            {
                AutoRegisterSchemas = false,
                UseSchemaId = 1
            };
            var serializer = new AvroSerializer<User>(schemaRegistryClient, config);
            var deserializer = new AvroDeserializer<User>(schemaRegistryClient, null);

            var user = new User
            {
                favorite_color = "blue",
                favorite_number = 100,
                name = "awesome"
            };

            Headers headers = new Headers();
            var bytes = await serializer.SerializeAsync(user, new SerializationContext(MessageComponentType.Value, testTopic, headers));
            var result = await deserializer.DeserializeAsync(bytes, false, new SerializationContext(MessageComponentType.Value, testTopic, headers));

            Assert.Equal("awesome", result.name);
            Assert.Equal(user.favorite_color, result.favorite_color);
            Assert.Equal(user.favorite_number, result.favorite_number);
        }

        [Fact]
        public async Task ISpecificRecordStrings()
        {
            var schemaStr = "{\"type\":\"string\"}";
            var schema = new RegisteredSchema("topic1-value", 1, 1, schemaStr, SchemaType.Avro, null);
            store[schemaStr] = 1;
            subjectStore["topic1-value"] = new List<RegisteredSchema> { schema };

            schema = new RegisteredSchema("topic2-value", 1, 2, schemaStr, SchemaType.Avro, null);
            schema.Metadata = new Metadata(null, new Dictionary<string, string>
            {
                { "confluent:version", "1" }
            }, null);
            store[schemaStr] = 2;
            subjectStore["topic2-value"] = new List<RegisteredSchema> { schema };

            var config = new AvroSerializerConfig
            {
                AutoRegisterSchemas = false,
                SubjectNameStrategy = SubjectNameStrategy.Topic
            };
            var serializer = new AvroSerializer<String>(schemaRegistryClient, config);

            Headers headers = new Headers();
            var bytes = await serializer.SerializeAsync("hi", new SerializationContext(MessageComponentType.Value, "topic1", headers));
            Assert.Equal(1, bytes[4]);

            bytes = await serializer.SerializeAsync("world", new SerializationContext(MessageComponentType.Value, "topic2", headers));
            Assert.Equal(2, bytes[4]);

            bytes = await serializer.SerializeAsync("hi", new SerializationContext(MessageComponentType.Value, "topic1", headers));
            Assert.Equal(1, bytes[4]);

            bytes = await serializer.SerializeAsync("world", new SerializationContext(MessageComponentType.Value, "topic2", headers));
            Assert.Equal(2, bytes[4]);
        }

        [Fact]
        public async Task ISpecificRecordRecordNameStrategy()
        {
            var serializerConfig = new AvroSerializerConfig
            {
                SubjectNameStrategy = SubjectNameStrategy.Record
            };
            var serializer = new AvroSerializer<User>(schemaRegistryClient, serializerConfig);
            var deserializerConfig = new AvroDeserializerConfig
            {
                SubjectNameStrategy = SubjectNameStrategy.Record
            };
            var deserializer = new AvroDeserializer<User>(schemaRegistryClient, deserializerConfig);

            var user = new User
            {
                favorite_color = "blue",
                favorite_number = 100,
                name = "awesome"
            };

            var bytes = await serializer.SerializeAsync(user, new SerializationContext(MessageComponentType.Value, testTopic));
            var result = await deserializer.DeserializeAsync(bytes, false, new SerializationContext(MessageComponentType.Value, testTopic));

            Assert.Equal(user.name, result.name);
            Assert.Equal(user.favorite_color, result.favorite_color);
            Assert.Equal(user.favorite_number, result.favorite_number);
            
            // serialize second object
            user = new User
            {
                favorite_color = "red",
                favorite_number = 100,
                name = "awesome"
            };

            bytes = await serializer.SerializeAsync(user, new SerializationContext(MessageComponentType.Value, testTopic));
            result = await deserializer.DeserializeAsync(bytes, false, new SerializationContext(MessageComponentType.Value, testTopic));

            Assert.Equal(user.name, result.name);
            Assert.Equal(user.favorite_color, result.favorite_color);
            Assert.Equal(user.favorite_number, result.favorite_number);
        }

        [Fact]
        public async Task ISpecificRecordAssociatedNameStrategy()
        {
            // Setup association for the topic
            var associatedSubject = "my-associated-subject-value";
            var association = new Association(
                subject: associatedSubject,
                guid: Guid.NewGuid().ToString(),
                resourceName: testTopic,
                resourceNamespace: "-",
                resourceId: "resource-id-1",
                resourceType: "topic",
                associationType: "value",
                lifecycle: "WEAK",
                frozen: false
            );
            associationStore[$"-/{testTopic}"] = new List<Association> { association };

            // Pre-register the schema under the associated subject
            var schemaStr = User._SCHEMA.ToString();
            var schema = new RegisteredSchema(associatedSubject, 1, 1, schemaStr, SchemaType.Avro, null);
            store[schemaStr] = 1;
            subjectStore[associatedSubject] = new List<RegisteredSchema> { schema };

            var serializerConfig = new AvroSerializerConfig
            {
                AutoRegisterSchemas = false,
                UseLatestVersion = true,
                SubjectNameStrategy = SubjectNameStrategy.Associated
            };
            var serializer = new AvroSerializer<User>(schemaRegistryClient, serializerConfig);
            var deserializerConfig = new AvroDeserializerConfig
            {
                SubjectNameStrategy = SubjectNameStrategy.Associated
            };
            var deserializer = new AvroDeserializer<User>(schemaRegistryClient, deserializerConfig);

            var user = new User
            {
                favorite_color = "blue",
                favorite_number = 100,
                name = "awesome"
            };

            var bytes = await serializer.SerializeAsync(user, new SerializationContext(MessageComponentType.Value, testTopic));
            var result = await deserializer.DeserializeAsync(bytes, false, new SerializationContext(MessageComponentType.Value, testTopic));

            Assert.Equal(user.name, result.name);
            Assert.Equal(user.favorite_color, result.favorite_color);
            Assert.Equal(user.favorite_number, result.favorite_number);
        }

        [Fact]
        public async Task ISpecificRecordAssociatedNameStrategyWithFallback()
        {
            // No association is set up, so it should fall back to TopicNameStrategy
            var schemaStr = User._SCHEMA.ToString();
            var schema = new RegisteredSchema("topic-value", 1, 1, schemaStr, SchemaType.Avro, null);
            store[schemaStr] = 1;
            subjectStore["topic-value"] = new List<RegisteredSchema> { schema };

            var serializerConfig = new AvroSerializerConfig
            {
                AutoRegisterSchemas = false,
                UseLatestVersion = true,
                SubjectNameStrategy = SubjectNameStrategy.Associated
            };
            var serializer = new AvroSerializer<User>(schemaRegistryClient, serializerConfig);
            var deserializerConfig = new AvroDeserializerConfig
            {
                SubjectNameStrategy = SubjectNameStrategy.Associated
            };
            var deserializer = new AvroDeserializer<User>(schemaRegistryClient, deserializerConfig);

            var user = new User
            {
                favorite_color = "green",
                favorite_number = 42,
                name = "fallback"
            };

            var bytes = await serializer.SerializeAsync(user, new SerializationContext(MessageComponentType.Value, testTopic));
            var result = await deserializer.DeserializeAsync(bytes, false, new SerializationContext(MessageComponentType.Value, testTopic));

            Assert.Equal(user.name, result.name);
            Assert.Equal(user.favorite_color, result.favorite_color);
            Assert.Equal(user.favorite_number, result.favorite_number);
        }

        [Fact]
        public async Task ISpecificRecordAssociatedNameStrategyWithKafkaClusterId()
        {
            // Setup association for the topic with a specific kafka cluster ID as namespace
            var kafkaClusterId = "lkc-12345";
            var associatedSubject = "cluster-specific-subject-value";
            var association = new Association(
                subject: associatedSubject,
                guid: Guid.NewGuid().ToString(),
                resourceName: testTopic,
                resourceNamespace: kafkaClusterId,
                resourceId: "resource-id-2",
                resourceType: "topic",
                associationType: "value",
                lifecycle: "WEAK",
                frozen: false
            );
            associationStore[$"{kafkaClusterId}/{testTopic}"] = new List<Association> { association };

            // Pre-register the schema under the associated subject
            var schemaStr = User._SCHEMA.ToString();
            var schema = new RegisteredSchema(associatedSubject, 1, 1, schemaStr, SchemaType.Avro, null);
            store[schemaStr] = 1;
            subjectStore[associatedSubject] = new List<RegisteredSchema> { schema };

            // Create config with kafka.cluster.id
            var configDict = new Dictionary<string, string>
            {
                { AssociatedNameStrategy.KafkaClusterIdConfig, kafkaClusterId }
            };
            var serializerConfig = new AvroSerializerConfig(configDict)
            {
                AutoRegisterSchemas = false,
                UseLatestVersion = true,
                SubjectNameStrategy = SubjectNameStrategy.Associated
            };
            var serializer = new AvroSerializer<User>(schemaRegistryClient, serializerConfig);
            
            var deserializerConfig = new AvroDeserializerConfig(configDict)
            {
                SubjectNameStrategy = SubjectNameStrategy.Associated
            };
            var deserializer = new AvroDeserializer<User>(schemaRegistryClient, deserializerConfig);

            var user = new User
            {
                favorite_color = "purple",
                favorite_number = 777,
                name = "cluster-user"
            };

            var bytes = await serializer.SerializeAsync(user, new SerializationContext(MessageComponentType.Value, testTopic));
            var result = await deserializer.DeserializeAsync(bytes, false, new SerializationContext(MessageComponentType.Value, testTopic));

            Assert.Equal(user.name, result.name);
            Assert.Equal(user.favorite_color, result.favorite_color);
            Assert.Equal(user.favorite_number, result.favorite_number);
        }

        [Fact]
        public async Task ISpecificRecordCELCondition()
        {
            var schemaStr = User._SCHEMA.ToString();
            var schema = new RegisteredSchema("topic-value", 1, 1, schemaStr, SchemaType.Avro, null);
            schema.RuleSet = new RuleSet(new List<Rule>(),
                new List<Rule>
                {
                    new Rule("testCEL", RuleKind.Condition, RuleMode.Write, "CEL", null, null, 
                        "message.name == 'awesome'", null, null, false)
                }
            );
            store[schemaStr] = 1;
            subjectStore["topic-value"] = new List<RegisteredSchema> { schema }; 
            var config = new AvroSerializerConfig
            {
                AutoRegisterSchemas = false,
                UseLatestVersion = true
            };
            var serializer = new AvroSerializer<User>(schemaRegistryClient, config);
            var deserializer = new AvroDeserializer<User>(schemaRegistryClient, null);

            var user = new User
            {
                favorite_color = "blue",
                favorite_number = 100,
                name = "awesome"
            };

            Headers headers = new Headers();
            var bytes = await serializer.SerializeAsync(user, new SerializationContext(MessageComponentType.Value, testTopic, headers));
            var result = await deserializer.DeserializeAsync(bytes, false, new SerializationContext(MessageComponentType.Value, testTopic, headers));

            Assert.Equal("awesome", result.name);
            Assert.Equal(user.favorite_color, result.favorite_color);
            Assert.Equal(user.favorite_number, result.favorite_number);
        }

        [Fact]
        public async Task ISpecificRecordCELConditionFail()
        {
            var schemaStr = User._SCHEMA.ToString();
            var schema = new RegisteredSchema("topic-value", 1, 1, schemaStr, SchemaType.Avro, null);
            schema.RuleSet = new RuleSet(new List<Rule>(),
                new List<Rule>
                {
                    new Rule("testCEL", RuleKind.Condition, RuleMode.Write, "CEL", null, null, 
                        "message.name != 'awesome'", null, null, false)
                }
            );
            store[schemaStr] = 1;
            subjectStore["topic-value"] = new List<RegisteredSchema> { schema }; 
            var config = new AvroSerializerConfig
            {
                AutoRegisterSchemas = false,
                UseLatestVersion = true
            };
            var serializer = new AvroSerializer<User>(schemaRegistryClient, config);

            var user = new User
            {
                favorite_color = "blue",
                favorite_number = 100,
                name = "awesome"
            };

            Headers headers = new Headers();
            await Assert.ThrowsAnyAsync<Exception>(() => serializer.SerializeAsync(user, new SerializationContext(MessageComponentType.Value, testTopic, headers)));
        }

        [Fact]
        public async Task ISpecificRecordCELFieldTransform()
        {
            var schemaStr = User._SCHEMA.ToString();
            var schema = new RegisteredSchema("topic-value", 1, 1, schemaStr, SchemaType.Avro, null);
            schema.RuleSet = new RuleSet(new List<Rule>(),
                new List<Rule>
                {
                    new Rule("testCEL", RuleKind.Transform, RuleMode.Write, "CEL_FIELD", null, null,
                        "typeName == 'STRING' ; value + '-suffix'", null, null, false)
                }
            );
            store[schemaStr] = 1;
            subjectStore["topic-value"] = new List<RegisteredSchema> { schema };
            var config = new AvroSerializerConfig
            {
                AutoRegisterSchemas = false,
                UseLatestVersion = true
            };
            var serializer = new AvroSerializer<User>(schemaRegistryClient, config);
            var deserializer = new AvroDeserializer<User>(schemaRegistryClient, null);

            var user = new User
            {
                favorite_color = "blue",
                favorite_number = 100,
                name = "awesome"
            };

            Headers headers = new Headers();
            var bytes = await serializer.SerializeAsync(user, new SerializationContext(MessageComponentType.Value, testTopic, headers));
            var result = await deserializer.DeserializeAsync(bytes, false, new SerializationContext(MessageComponentType.Value, testTopic, headers));

            Assert.Equal("awesome-suffix", result.name);
            Assert.Equal("blue-suffix", result.favorite_color);
            Assert.Equal(user.favorite_number, result.favorite_number);
        }

        [Fact]
        public async Task ISpecificRecordCELFieldTransformMissingProp()
        {
            var schemaStr =
                "{\"type\":\"record\",\"name\":\"User\",\"namespace\":\"Confluent.Kafka.Examples.AvroSpecific\",\"fields\":[" +
                "{\"name\":\"name\",\"type\":\"string\"}," +
                "{\"name\":\"favorite_number\",\"type\":[\"int\",\"null\"]}," +
                "{\"name\":\"favorite_color\",\"type\":[\"string\",\"null\"]}," +
                "{\"name\":\"missing\",\"type\":[\"null\",\"string\"],\"default\":null}]}";

            var schema = new RegisteredSchema("topic-value", 1, 1, schemaStr, SchemaType.Avro, null);
            schema.RuleSet = new RuleSet(new List<Rule>(),
                new List<Rule>
                {
                    new Rule("testCEL", RuleKind.Transform, RuleMode.WriteRead, "CEL_FIELD", null, null,
                        "typeName == 'STRING' ; value + '-suffix'", null, null, false)
                }
            );
            store[schemaStr] = 1;
            subjectStore["topic-value"] = new List<RegisteredSchema> { schema };
            var config = new AvroSerializerConfig
            {
                AutoRegisterSchemas = false,
                UseLatestVersion = true
            };
            var serializer = new AvroSerializer<UserWithPic>(schemaRegistryClient, config);
            var deserializer = new AvroDeserializer<User>(schemaRegistryClient, null);

            var pic = new byte[] { 1, 2, 3 };
            var user = new UserWithPic()
            {
                favorite_color = "blue",
                favorite_number = 100,
                name = "awesome",
                picture = pic
            };

            Headers headers = new Headers();
            var bytes = await serializer.SerializeAsync(user, new SerializationContext(MessageComponentType.Value, testTopic, headers));
            var result = await deserializer.DeserializeAsync(bytes, false, new SerializationContext(MessageComponentType.Value, testTopic, headers));

            Assert.Equal("awesome-suffix-suffix", result.name);
            Assert.Equal("blue-suffix-suffix", result.favorite_color);
            Assert.Equal(user.favorite_number, result.favorite_number);
        }

        [Fact]
        public async Task ISpecificRecordCELFieldTransformDisable()
        {
            var schemaStr = User._SCHEMA.ToString();
            var schema = new RegisteredSchema("topic-value", 1, 1, schemaStr, SchemaType.Avro, null);
            schema.RuleSet = new RuleSet(new List<Rule>(),
                new List<Rule>
                {
                    new Rule("testCEL", RuleKind.Transform, RuleMode.Write, "CEL_FIELD", null, null, 
                        "typeName == 'STRING' ; value + '-suffix'", null, null, false)
                }
            );
            store[schemaStr] = 1;
            subjectStore["topic-value"] = new List<RegisteredSchema> { schema }; 
            var config = new AvroSerializerConfig
            {
                AutoRegisterSchemas = false,
                UseLatestVersion = true
            };
            RuleRegistry registry = new RuleRegistry();
            registry.RegisterExecutor(new CelFieldExecutor());
            registry.RegisterOverride(new RuleOverride("CEL_FIELD", null, null, true));
            var serializer = new AvroSerializer<User>(schemaRegistryClient, config, registry);
            var deserializer = new AvroDeserializer<User>(schemaRegistryClient, null);

            var user = new User
            {
                favorite_color = "blue",
                favorite_number = 100,
                name = "awesome"
            };

            Headers headers = new Headers();
            var bytes = await serializer.SerializeAsync(user, new SerializationContext(MessageComponentType.Value, testTopic, headers));
            var result = await deserializer.DeserializeAsync(bytes, false, new SerializationContext(MessageComponentType.Value, testTopic, headers));

            Assert.Equal("awesome", result.name);
            Assert.Equal("blue", result.favorite_color);
            Assert.Equal(user.favorite_number, result.favorite_number);
        }

        [Fact]
        public async Task ISpecificRecordCELFieldTransformComplex()
        {
            var schemaStr = Complex._SCHEMA.ToString();
            var schema = new RegisteredSchema("topic-value", 1, 1, schemaStr, SchemaType.Avro, null);
            schema.RuleSet = new RuleSet(new List<Rule>(),
                new List<Rule>
                {
                    new Rule("testCEL", RuleKind.Transform, RuleMode.Write, "CEL_FIELD", null, null,
                        "typeName == 'STRING' ; value + '-suffix'", null, null, false)
                }
            );
            store[schemaStr] = 1;
            subjectStore["topic-value"] = new List<RegisteredSchema> { schema };
            var config = new AvroSerializerConfig
            {
                AutoRegisterSchemas = false,
                UseLatestVersion = true
            };
            var serializer = new AvroSerializer<Complex>(schemaRegistryClient, config);
            var deserializer = new AvroDeserializer<Complex>(schemaRegistryClient, null);

            var user = new Complex
            {
                arrayField = new List<string>() {"hello"},
                mapField = new Dictionary<string, string>() {{"key", "world"}},
                unionField = "bye"
            };

            Headers headers = new Headers();
            var bytes = await serializer.SerializeAsync(user, new SerializationContext(MessageComponentType.Value, testTopic, headers));
            var result = await deserializer.DeserializeAsync(bytes, false, new SerializationContext(MessageComponentType.Value, testTopic, headers));

            Assert.Equal("hello-suffix", result.arrayField[0]);
            Assert.Equal("world-suffix", result.mapField["key"]);
            Assert.Equal("bye-suffix", result.unionField);
        }

        [Fact]
        public async Task ISpecificRecordCELFieldCondition()
        {
            var schemaStr = User._SCHEMA.ToString();
            var schema = new RegisteredSchema("topic-value", 1, 1, schemaStr, SchemaType.Avro, null);
            schema.RuleSet = new RuleSet(new List<Rule>(),
                new List<Rule>
                {
                    new Rule("testCEL", RuleKind.Condition, RuleMode.Write, "CEL_FIELD", null, null, 
                        "name == 'name' ; value == 'awesome'", null, null, false)
                }
            );
            store[schemaStr] = 1;
            subjectStore["topic-value"] = new List<RegisteredSchema> { schema }; 
            var config = new AvroSerializerConfig
            {
                AutoRegisterSchemas = false,
                UseLatestVersion = true
            };
            var serializer = new AvroSerializer<User>(schemaRegistryClient, config);
            var deserializer = new AvroDeserializer<User>(schemaRegistryClient, null);

            var user = new User
            {
                favorite_color = "blue",
                favorite_number = 100,
                name = "awesome"
            };

            Headers headers = new Headers();
            var bytes = await serializer.SerializeAsync(user, new SerializationContext(MessageComponentType.Value, testTopic, headers));
            var result = await deserializer.DeserializeAsync(bytes, false, new SerializationContext(MessageComponentType.Value, testTopic, headers));

            Assert.Equal("awesome", result.name);
            Assert.Equal("blue", result.favorite_color);
            Assert.Equal(user.favorite_number, result.favorite_number);
        }

        [Fact]
        public async Task ISpecificRecordCELFieldConditionFail()
        {
            var schemaStr = User._SCHEMA.ToString();
            var schema = new RegisteredSchema("topic-value", 1, 1, schemaStr, SchemaType.Avro, null);
            schema.RuleSet = new RuleSet(new List<Rule>(),
                new List<Rule>
                {
                    new Rule("testCEL", RuleKind.Condition, RuleMode.Write, "CEL_FIELD", null, null, 
                        "name == 'name' ; value != 'awesome'", null, null, false)
                }
            );
            store[schemaStr] = 1;
            subjectStore["topic-value"] = new List<RegisteredSchema> { schema }; 
            var config = new AvroSerializerConfig
            {
                AutoRegisterSchemas = false,
                UseLatestVersion = true
            };
            var serializer = new AvroSerializer<User>(schemaRegistryClient, config);

            var user = new User
            {
                favorite_color = "blue",
                favorite_number = 100,
                name = "awesome"
            };

            Headers headers = new Headers();
            await Assert.ThrowsAnyAsync<Exception>(() => serializer.SerializeAsync(user, new SerializationContext(MessageComponentType.Value, testTopic, headers)));
        }

        [Fact]
        public async Task ISpecificRecordFieldEncryption()
        {
            var schemaStr = "{\"type\":\"record\",\"name\":\"UserWithPic\",\"namespace\":\"Confluent.Kafka.Examples.AvroSpecific" +
                    "\",\"fields\":[{\"name\":\"name\",\"type\":\"string\"},{\"name\":\"favorite_number\"," +
                    "\"type\":[\"int\",\"null\"]},{\"name\":\"favorite_color\",\"type\":[\"string\",\"null\"]}," +
                    "{\"name\":\"picture\",\"type\":[\"null\",\"bytes\"],\"default\":null}]}";

            var schema = new RegisteredSchema("topic-value", 1, 1, schemaStr, SchemaType.Avro, null);
            schema.Metadata = new Metadata(new Dictionary<string, ISet<string>>
                {
                    ["Confluent.Kafka.Examples.AvroSpecific.UserWithPic.name"] = new HashSet<string> { "PII" },
                    ["Confluent.Kafka.Examples.AvroSpecific.UserWithPic.picture"] = new HashSet<string> { "PII" }

                }, new Dictionary<string, string>(), new HashSet<string>()
            );
            schema.RuleSet = new RuleSet(new List<Rule>(),
                new List<Rule>
                {
                    new Rule("encryptPII", RuleKind.Transform, RuleMode.WriteRead, "ENCRYPT", new HashSet<string>
                    {
                        "PII"
                    }, new Dictionary<string, string>
                    {
                        ["encrypt.kek.name"] = "kek1",
                        ["encrypt.kms.type"] = "local-kms",
                        ["encrypt.kms.key.id"] = "mykey"
                    })
                }
            );
            store[schemaStr] = 1;
            subjectStore["topic-value"] = new List<RegisteredSchema> { schema };
            var config = new AvroSerializerConfig
            {
                AutoRegisterSchemas = false,
                UseLatestVersion = true
            };
            config.Set("rules.secret", "mysecret");
            RuleRegistry ruleRegistry = new RuleRegistry();
            IRuleExecutor ruleExecutor = new FieldEncryptionExecutor(dekRegistryClient, clock);
            ruleRegistry.RegisterExecutor(ruleExecutor);
            var serializer = new AvroSerializer<UserWithPic>(schemaRegistryClient, config, ruleRegistry);
            var deserializer = new AvroDeserializer<UserWithPic>(schemaRegistryClient, null, ruleRegistry);

            var pic = new byte[] { 1, 2, 3 };
            var user = new UserWithPic()
            {
                favorite_color = "blue",
                favorite_number = 100,
                name = "awesome",
                picture = pic
            };

            Headers headers = new Headers();
            var bytes = await serializer.SerializeAsync(user, new SerializationContext(MessageComponentType.Value, testTopic, headers));
            var result = await deserializer.DeserializeAsync(bytes, false, new SerializationContext(MessageComponentType.Value, testTopic, headers));

            // The user name has been modified
            Assert.Equal("awesome", result.name);
            Assert.Equal(user.favorite_color, result.favorite_color);
            Assert.Equal(user.favorite_number, result.favorite_number);
            Assert.True(pic.SequenceEqual(result.picture));
        }

        [Fact]
        public async Task ISpecificRecordPayloadEncryption()
        {
            var schemaStr = "{\"type\":\"record\",\"name\":\"UserWithPic\",\"namespace\":\"Confluent.Kafka.Examples.AvroSpecific" +
                    "\",\"fields\":[{\"name\":\"name\",\"type\":\"string\"},{\"name\":\"favorite_number\"," +
                    "\"type\":[\"int\",\"null\"]},{\"name\":\"favorite_color\",\"type\":[\"string\",\"null\"]}," +
                    "{\"name\":\"picture\",\"type\":[\"null\",\"bytes\"],\"default\":null}]}";

            var schema = new RegisteredSchema("topic-value", 1, 1, schemaStr, SchemaType.Avro, null);
            schema.Metadata = new Metadata(new Dictionary<string, ISet<string>>
                {
                    ["Confluent.Kafka.Examples.AvroSpecific.UserWithPic.name"] = new HashSet<string> { "PII" },
                    ["Confluent.Kafka.Examples.AvroSpecific.UserWithPic.picture"] = new HashSet<string> { "PII" }

                }, new Dictionary<string, string>(), new HashSet<string>()
            );
            schema.RuleSet = new RuleSet(new List<Rule>(), new List<Rule>(),
                new List<Rule>
                {
                    new Rule("encryptPII", RuleKind.Transform, RuleMode.WriteRead, "ENCRYPT_PAYLOAD", null,
                    new Dictionary<string, string>
                    {
                        ["encrypt.kek.name"] = "kek1",
                        ["encrypt.kms.type"] = "local-kms",
                        ["encrypt.kms.key.id"] = "mykey"
                    })
                }
            );
            store[schemaStr] = 1;
            subjectStore["topic-value"] = new List<RegisteredSchema> { schema };
            var config = new AvroSerializerConfig
            {
                AutoRegisterSchemas = false,
                UseLatestVersion = true
            };
            config.Set("rules.secret", "mysecret");
            RuleRegistry ruleRegistry = new RuleRegistry();
            IRuleExecutor ruleExecutor = new EncryptionExecutor(dekRegistryClient, clock);
            ruleRegistry.RegisterExecutor(ruleExecutor);
            var serializer = new AvroSerializer<UserWithPic>(schemaRegistryClient, config, ruleRegistry);
            var deserializer = new AvroDeserializer<UserWithPic>(schemaRegistryClient, null, ruleRegistry);

            var pic = new byte[] { 1, 2, 3 };
            var user = new UserWithPic()
            {
                favorite_color = "blue",
                favorite_number = 100,
                name = "awesome",
                picture = pic
            };

            Headers headers = new Headers();
            var bytes = await serializer.SerializeAsync(user, new SerializationContext(MessageComponentType.Value, testTopic, headers));
            var result = await deserializer.DeserializeAsync(bytes, false, new SerializationContext(MessageComponentType.Value, testTopic, headers));

            // The user name has been modified
            Assert.Equal("awesome", result.name);
            Assert.Equal(user.favorite_color, result.favorite_color);
            Assert.Equal(user.favorite_number, result.favorite_number);
            Assert.True(pic.SequenceEqual(result.picture));
        }

        [Fact]
        public async Task ISpecificRecordEncryptionAlternateKeks()
        {
            var schemaStr = "{\"type\":\"record\",\"name\":\"UserWithPic\",\"namespace\":\"Confluent.Kafka.Examples.AvroSpecific" +
                    "\",\"fields\":[{\"name\":\"name\",\"type\":\"string\"},{\"name\":\"favorite_number\"," +
                    "\"type\":[\"int\",\"null\"]},{\"name\":\"favorite_color\",\"type\":[\"string\",\"null\"]}," +
                    "{\"name\":\"picture\",\"type\":[\"null\",\"bytes\"],\"default\":null}]}";

            var schema = new RegisteredSchema("topic-value", 1, 1, schemaStr, SchemaType.Avro, null);
            schema.Metadata = new Metadata(new Dictionary<string, ISet<string>>
                {
                    ["Confluent.Kafka.Examples.AvroSpecific.UserWithPic.name"] = new HashSet<string> { "PII" },
                    ["Confluent.Kafka.Examples.AvroSpecific.UserWithPic.picture"] = new HashSet<string> { "PII" }

                }, new Dictionary<string, string>(), new HashSet<string>()
            );
            schema.RuleSet = new RuleSet(new List<Rule>(), new List<Rule>(),
                new List<Rule>
                {
                    new Rule("encryptPII", RuleKind.Transform, RuleMode.WriteRead, "ENCRYPT_PAYLOAD", null,
                    new Dictionary<string, string>
                    {
                        ["encrypt.kek.name"] = "kek1",
                        ["encrypt.kms.type"] = "local-kms",
                        ["encrypt.kms.key.id"] = "mykey"
                    })
                }
            );
            store[schemaStr] = 1;
            subjectStore["topic-value"] = new List<RegisteredSchema> { schema };
            var config = new AvroSerializerConfig
            {
                AutoRegisterSchemas = false,
                UseLatestVersion = true
            };
            config.Set("rules.secret", "mysecret");
            config.Set("rules.encrypt.alternate.kms.key.ids", "mykey2,mykey3");
            RuleRegistry ruleRegistry = new RuleRegistry();
            IRuleExecutor ruleExecutor = new EncryptionExecutor(dekRegistryClient, clock);
            ruleRegistry.RegisterExecutor(ruleExecutor);
            var serializer = new AvroSerializer<UserWithPic>(schemaRegistryClient, config, ruleRegistry);
            var deserializer = new AvroDeserializer<UserWithPic>(schemaRegistryClient, null, ruleRegistry);

            var pic = new byte[] { 1, 2, 3 };
            var user = new UserWithPic()
            {
                favorite_color = "blue",
                favorite_number = 100,
                name = "awesome",
                picture = pic
            };

            Headers headers = new Headers();
            var bytes = await serializer.SerializeAsync(user, new SerializationContext(MessageComponentType.Value, testTopic, headers));
            var result = await deserializer.DeserializeAsync(bytes, false, new SerializationContext(MessageComponentType.Value, testTopic, headers));

            // The user name has been modified
            Assert.Equal("awesome", result.name);
            Assert.Equal(user.favorite_color, result.favorite_color);
            Assert.Equal(user.favorite_number, result.favorite_number);
            Assert.True(pic.SequenceEqual(result.picture));
        }

        [Fact]
        public async Task ISpecificRecordFieldEncryptionDekRotation()
        {
            var schemaStr =
                "{\"type\":\"record\",\"name\":\"User\",\"namespace\":\"Confluent.Kafka.Examples.AvroSpecific" +
                "\",\"fields\":[{\"name\":\"name\",\"type\":\"string\"},{\"name\":\"favorite_number\"," +
                "\"type\":[\"int\",\"null\"]},{\"name\":\"favorite_color\",\"type\":[\"string\",\"null\"]}]}";

            var schema = new RegisteredSchema("topic-value", 1, 1, schemaStr, SchemaType.Avro, null);
            schema.Metadata = new Metadata(new Dictionary<string, ISet<string>>
                {
                    ["Confluent.Kafka.Examples.AvroSpecific.User.name"] = new HashSet<string> { "PII" },

                }, new Dictionary<string, string>(), new HashSet<string>()
            );
            schema.RuleSet = new RuleSet(new List<Rule>(),
                new List<Rule>
                {
                    new Rule("encryptPII", RuleKind.Transform, RuleMode.WriteRead, "ENCRYPT", new HashSet<string>
                    {
                        "PII"
                    }, new Dictionary<string, string>
                    {
                        ["encrypt.kek.name"] = "kek1",
                        ["encrypt.kms.type"] = "local-kms",
                        ["encrypt.kms.key.id"] = "mykey",
                        ["encrypt.dek.expiry.days"] = "1"
                    })
                }
            );
            store[schemaStr] = 1;
            subjectStore["topic-value"] = new List<RegisteredSchema> { schema }; 
            var config = new AvroSerializerConfig
            {
                AutoRegisterSchemas = false,
                UseLatestVersion = true
            };
            config.Set("rules.secret", "mysecret");
            RuleRegistry ruleRegistry = new RuleRegistry();
            IRuleExecutor ruleExecutor = new FieldEncryptionExecutor(dekRegistryClient, clock);
            ruleRegistry.RegisterExecutor(ruleExecutor);
            var serializer = new AvroSerializer<User>(schemaRegistryClient, config, ruleRegistry);
            var deserializer = new AvroDeserializer<User>(schemaRegistryClient, null, ruleRegistry);

            var user = new User()
            {
                favorite_color = "blue",
                favorite_number = 100,
                name = "awesome"
            };

            Headers headers = new Headers();
            var bytes = await serializer.SerializeAsync(user, new SerializationContext(MessageComponentType.Value, testTopic, headers));
            var result = await deserializer.DeserializeAsync(bytes, false, new SerializationContext(MessageComponentType.Value, testTopic, headers));

            // The user name has been modified
            Assert.Equal("awesome", result.name);
            Assert.Equal(user.favorite_color, result.favorite_color);
            Assert.Equal(user.favorite_number, result.favorite_number);

            RegisteredDek dek = await dekRegistryClient.GetDekVersionAsync(
                "kek1", "topic-value", -1, DekFormat.AES256_GCM, false);
            Assert.Equal(1, dek.Version);

            // Advance 2 days
            now += 2 * 24 * 60 * 60 * 1000;

            user = new User()
            {
                favorite_color = "blue",
                favorite_number = 100,
                name = "awesome"
            };

            bytes = await serializer.SerializeAsync(user, new SerializationContext(MessageComponentType.Value, testTopic, headers));
            result = await deserializer.DeserializeAsync(bytes, false, new SerializationContext(MessageComponentType.Value, testTopic, headers));

            // The user name has been modified
            Assert.Equal("awesome", result.name);
            Assert.Equal(user.favorite_color, result.favorite_color);
            Assert.Equal(user.favorite_number, result.favorite_number);

            dek = await dekRegistryClient.GetDekVersionAsync(
                "kek1", "topic-value", -1, DekFormat.AES256_GCM, false);
            Assert.Equal(2, dek.Version);

            // Advance 2 days
            now += 2 * 24 * 60 * 60 * 1000;

            user = new User()
            {
                favorite_color = "blue",
                favorite_number = 100,
                name = "awesome"
            };

            bytes = await serializer.SerializeAsync(user, new SerializationContext(MessageComponentType.Value, testTopic, headers));
            result = await deserializer.DeserializeAsync(bytes, false, new SerializationContext(MessageComponentType.Value, testTopic, headers));

            // The user name has been modified
            Assert.Equal("awesome", result.name);
            Assert.Equal(user.favorite_color, result.favorite_color);
            Assert.Equal(user.favorite_number, result.favorite_number);

            dek = await dekRegistryClient.GetDekVersionAsync(
                "kek1", "topic-value", -1, DekFormat.AES256_GCM, false);
            Assert.Equal(3, dek.Version);
        }

        [Fact]
        public async Task ISpecificRecordJSONataFullyCompatible()
        {
            var rule1To2 = "$merge([$sift($, function($v, $k) {$k != 'name'}), {'full_name': $.'name'}])";
            var rule2To1 = "$merge([$sift($, function($v, $k) {$k != 'full_name'}), {'name': $.'full_name'}])";
            var rule2To3 = "$merge([$sift($, function($v, $k) {$k != 'full_name'}), {'title': $.'full_name'}])";
            var rule3To2 = "$merge([$sift($, function($v, $k) {$k != 'title'}), {'full_name': $.'title'}])";

            var schemaStr = User._SCHEMA.ToString();
            var schema = new RegisteredSchema("topic-value", 1, 1, schemaStr, SchemaType.Avro, null);
            schema.Metadata = new Metadata(null, new Dictionary<string, string>
                {
                    { "application.version", "1"}
                    
                }, new HashSet<string>()
            );
            store[schemaStr] = 1;
            var config1 = new AvroSerializerConfig
            {
                AutoRegisterSchemas = false,
                UseLatestVersion = false,
                UseLatestWithMetadata = new Dictionary<string, string>{ { "application.version", "1"} }
            };
            var deserConfig1 = new AvroDeserializerConfig
            {
                UseLatestVersion = false,
                UseLatestWithMetadata = new Dictionary<string, string>{ { "application.version", "1"} }
            };
            var serializer1 = new AvroSerializer<User>(schemaRegistryClient, config1);
            var deserializer1 = new AvroDeserializer<User>(schemaRegistryClient, deserConfig1);

            var user = new User
            {
                favorite_color = "blue",
                favorite_number = 100,
                name = "awesome"
            };

            var newSchemaStr = NewUser._SCHEMA.ToString();
            var newSchema = new RegisteredSchema("topic-value", 2, 2, newSchemaStr, SchemaType.Avro, null);
            newSchema.Metadata = new Metadata(null, new Dictionary<string, string>
                {
                    { "application.version", "2"}
                    
                }, new HashSet<string>()
            );
            newSchema.RuleSet = new RuleSet(
                new List<Rule>
                {
                    new Rule("myRule1", RuleKind.Transform, RuleMode.Upgrade, "JSONATA", null, 
                        null, rule1To2, null, null, false),
                    new Rule("myRule2", RuleKind.Transform, RuleMode.Downgrade, "JSONATA", null, 
                        null, rule2To1, null, null, false)
                }, new List<Rule>()
            );
            var config2 = new AvroSerializerConfig
            {
                AutoRegisterSchemas = false,
                UseLatestVersion = false,
                UseLatestWithMetadata = new Dictionary<string, string>{ { "application.version", "2"} }
            };
            var deserConfig2 = new AvroDeserializerConfig
            {
                UseLatestVersion = false,
                UseLatestWithMetadata = new Dictionary<string, string>{ { "application.version", "2"} }
            };
            var serializer2 = new AvroSerializer<NewUser>(schemaRegistryClient, config2);
            var deserializer2 = new AvroDeserializer<NewUser>(schemaRegistryClient, deserConfig2);

            var newUser = new NewUser
            {
                favorite_color = "blue",
                favorite_number = 100,
                full_name = "awesome"
            };

            var newerSchemaStr = NewerUser._SCHEMA.ToString();
            var newerSchema = new RegisteredSchema("topic-value", 3, 3, newerSchemaStr, SchemaType.Avro, null);
            newerSchema.Metadata = new Metadata(null, new Dictionary<string, string>
                {
                    { "application.version", "3"}
                    
                }, new HashSet<string>()
            );
            newerSchema.RuleSet = new RuleSet(
                new List<Rule>
                {
                    new Rule("myRule1", RuleKind.Transform, RuleMode.Upgrade, "JSONATA", null, 
                        null, rule2To3, null, null, false),
                    new Rule("myRule2", RuleKind.Transform, RuleMode.Downgrade, "JSONATA", null, 
                        null, rule3To2, null, null, false)
                }, new List<Rule>()
            );
            var config3 = new AvroSerializerConfig
            {
                AutoRegisterSchemas = false,
                UseLatestVersion = false,
                UseLatestWithMetadata = new Dictionary<string, string>{ { "application.version", "3"} }
            };
            var deserConfig3 = new AvroDeserializerConfig
            {
                UseLatestVersion = false,
                UseLatestWithMetadata = new Dictionary<string, string>{ { "application.version", "3"} }
            };
            var serializer3 = new AvroSerializer<NewerUser>(schemaRegistryClient, config3);
            var deserializer3 = new AvroDeserializer<NewerUser>(schemaRegistryClient, deserConfig3);

            var newerUser = new NewerUser
            {
                favorite_color = "blue",
                favorite_number = 100,
                title = "awesome"
            };
            
            store[schemaStr] = 1;
            store[newSchemaStr] = 2;
            store[newerSchemaStr] = 3;
            subjectStore["topic-value"] = new List<RegisteredSchema> { schema, newSchema, newerSchema }; 

            Headers headers = new Headers();
            var bytes = await serializer1.SerializeAsync(user, new SerializationContext(MessageComponentType.Value, testTopic, headers));
            await ISpecificRecordDeserializeAllVersions(deserializer1, deserializer2, deserializer3, bytes, headers, user);
            
            bytes = await serializer2.SerializeAsync(newUser, new SerializationContext(MessageComponentType.Value, testTopic, headers));
            await ISpecificRecordDeserializeAllVersions(deserializer1, deserializer2, deserializer3, bytes, headers, user);
            
            bytes = await serializer3.SerializeAsync(newerUser, new SerializationContext(MessageComponentType.Value, testTopic, headers));
            await ISpecificRecordDeserializeAllVersions(deserializer1, deserializer2, deserializer3, bytes, headers, user);
        }

        private async Task ISpecificRecordDeserializeAllVersions(AvroDeserializer<User> deserializer1, 
            AvroDeserializer<NewUser> deserializer2, AvroDeserializer<NewerUser> deserializer3, 
            byte[] bytes, Headers headers, User user)
        {
            var result1 = await deserializer1.DeserializeAsync(bytes, false, new SerializationContext(MessageComponentType.Value, testTopic, headers));
            var result2 = await deserializer2.DeserializeAsync(bytes, false, new SerializationContext(MessageComponentType.Value, testTopic, headers));
            var result3 = await deserializer3.DeserializeAsync(bytes, false, new SerializationContext(MessageComponentType.Value, testTopic, headers));

            Assert.Equal("awesome", result1.name);
            Assert.Equal(user.favorite_color, result1.favorite_color);
            Assert.Equal(user.favorite_number, result1.favorite_number);

            Assert.Equal("awesome", result2.full_name);
            Assert.Equal(user.favorite_color, result2.favorite_color);
            Assert.Equal(user.favorite_number, result2.favorite_number);

            Assert.Equal("awesome", result3.title);
            Assert.Equal(user.favorite_color, result3.favorite_color);
            Assert.Equal(user.favorite_number, result3.favorite_number);
        }

        [Fact]
        public async Task GenericRecord()
        {
            var serializer = new AvroSerializer<GenericRecord>(schemaRegistryClient, null);
            var deserializer = new AvroDeserializer<GenericRecord>(schemaRegistryClient, null);

            var user = new GenericRecord((RecordSchema) User._SCHEMA);
            user.Add("name", "awesome");
            user.Add("favorite_number", 100);
            user.Add("favorite_color", "blue");

            Headers headers = new Headers();
            var bytes = await serializer.SerializeAsync(user, new SerializationContext(MessageComponentType.Value, testTopic, headers));
            var result = await deserializer.DeserializeAsync(bytes, false, new SerializationContext(MessageComponentType.Value, testTopic, headers));

            Assert.Equal(user["name"], result["name"]);
            Assert.Equal(user["favorite_color"], result["favorite_color"]);
            Assert.Equal(user["favorite_number"], result["favorite_number"]);

            // serialize second object
            user = new GenericRecord((RecordSchema) User._SCHEMA);
            user.Add("name", "cool");
            user.Add("favorite_number", 100);
            user.Add("favorite_color", "red");

            bytes = await serializer.SerializeAsync(user, new SerializationContext(MessageComponentType.Value, testTopic, headers));
            result = await deserializer.DeserializeAsync(bytes, false, new SerializationContext(MessageComponentType.Value, testTopic, headers));

            Assert.Equal(user["name"], result["name"]);
            Assert.Equal(user["favorite_color"], result["favorite_color"]);
            Assert.Equal(user["favorite_number"], result["favorite_number"]);
        }

        [Fact]
        public async Task GenericRecordWithGuidInHeader()
        {
            var config = new AvroSerializerConfig
            {
                AutoRegisterSchemas = true,
                SchemaIdStrategy = SchemaIdSerializerStrategy.Header
            };
            var serializer = new AvroSerializer<GenericRecord>(schemaRegistryClient, config);
            var deserializer = new AvroDeserializer<GenericRecord>(schemaRegistryClient, null);

            var user = new GenericRecord((RecordSchema)User._SCHEMA);
            user.Add("name", "awesome");
            user.Add("favorite_number", 100);
            user.Add("favorite_color", "blue");

            Headers headers = new Headers();
            var bytes = await serializer.SerializeAsync(user,
                new SerializationContext(MessageComponentType.Value, testTopic, headers));
            var result = await deserializer.DeserializeAsync(bytes, false,
                new SerializationContext(MessageComponentType.Value, testTopic, headers));

            Assert.Equal(user["name"], result["name"]);
            Assert.Equal(user["favorite_color"], result["favorite_color"]);
            Assert.Equal(user["favorite_number"], result["favorite_number"]);

            // serialize second object
            user = new GenericRecord((RecordSchema)User._SCHEMA);
            user.Add("name", "cool");
            user.Add("favorite_number", 100);
            user.Add("favorite_color", "red");

            bytes = await serializer.SerializeAsync(user,
                new SerializationContext(MessageComponentType.Value, testTopic, headers));

            result = await deserializer.DeserializeAsync(bytes, false,
                new SerializationContext(MessageComponentType.Value, testTopic, headers));

            Assert.Equal(user["name"], result["name"]);
            Assert.Equal(user["favorite_color"], result["favorite_color"]);
            Assert.Equal(user["favorite_number"], result["favorite_number"]);
        }

        [Fact]
        public async Task GenericRecordWithReferences()
        {
            var subject1 = "topic-value";
            var subject2 = "ref";

            var registeredSchema2 = new RegisteredSchema(subject2, 1, 1, schema2, SchemaType.Avro, null);
            store[schema2] = 1;
            subjectStore[subject2] = new List<RegisteredSchema> { registeredSchema2 };

            var refs = new List<SchemaReference> { new SchemaReference("test2", subject2, 1) };
            var registeredSchema1 = new RegisteredSchema(subject1, 1, 2, schema1, SchemaType.Avro, refs);
            store[schema1] = 2;
            subjectStore[subject1] = new List<RegisteredSchema> { registeredSchema1 };

            var config = new AvroSerializerConfig
            {
                UseLatestVersion = true,
                AutoRegisterSchemas = false,
                SubjectNameStrategy = SubjectNameStrategy.Topic
            };

            Avro.RecordSchema parsedSchema2 = (RecordSchema) Avro.Schema.Parse(schema2);
            SchemaNames schemaNames = new SchemaNames();
            schemaNames.Add(parsedSchema2.SchemaName, parsedSchema2);
            Avro.Schema parsedSchema1 = Avro.Schema.Parse(schema1, schemaNames);

            var serializer = new AvroSerializer<GenericRecord>(schemaRegistryClient, config);
            var deserializer = new AvroDeserializer<GenericRecord>(schemaRegistryClient, null);
            var obj2 = new GenericRecord((RecordSchema) parsedSchema2);
            obj2.Add("intField", 123);
            obj2.Add("doubleField", 45.67);
            obj2.Add("stringField", "hi");
            obj2.Add("booleanField", true);
            obj2.Add("bytesField", new byte[]{1, 2, 3});

            var obj1 = new GenericRecord((RecordSchema) parsedSchema1);
            obj1.Add("refField", obj2);

            Headers headers = new Headers();
            var bytes = await serializer.SerializeAsync(obj1, new SerializationContext(MessageComponentType.Value, testTopic, headers));
            var result = await deserializer.DeserializeAsync(bytes, false, new SerializationContext(MessageComponentType.Value, testTopic, headers));

            var refField = (GenericRecord) result["refField"];
            Assert.Equal(obj2["intField"], refField["intField"]);
            Assert.Equal(obj2["doubleField"], refField["doubleField"]);
            Assert.Equal(obj2["stringField"], refField["stringField"]);
            Assert.Equal(obj2["booleanField"], refField["booleanField"]);
            Assert.Equal(obj2["bytesField"], refField["bytesField"]);
        }

        [Fact]
        public async Task GenericRecordSchemaEvolution()
        {
            var schemaStr1 = "{\n"
                             + "  \"name\": \"SchemaEvolution\",\n"
                             + "  \"type\": \"record\",\n"
                             + "  \"fields\": [\n"
                             + "    {\n"
                             + "      \"name\": \"fieldToDelete\",\n"
                             + "      \"type\": \"string\"\n"
                             + "    }\n"
                             + "  ]\n"
                             + "}";
            var schemaStr2 = "{\n"
                             + "  \"name\": \"SchemaEvolution\",\n"
                             + "  \"type\": \"record\",\n"
                             + "  \"fields\": [\n"
                             + "    {\n"
                             + "      \"name\": \"newOptionalField\",\n"
                             + "      \"type\": [\"string\", \"null\"],\n"
                             + "      \"default\": \"optional\"\n"
                             + "    }\n"
                             + "  ]\n"
                             + "}";

            var schema1 = new RegisteredSchema("topic-value", 1, 1, schemaStr1, SchemaType.Avro, null);
            var schema2 = new RegisteredSchema("topic-value", 2, 2, schemaStr2, SchemaType.Avro, null);
            store[schemaStr1] = 1;
            subjectStore["topic-value"] = new List<RegisteredSchema> { schema1 };
            var serConfig = new AvroSerializerConfig
            {
                AutoRegisterSchemas = false,
                UseLatestVersion = true
            };
            var serializer = new AvroSerializer<GenericRecord>(schemaRegistryClient, serConfig);
            var deserConfig = new AvroDeserializerConfig
            {
                UseLatestVersion = true
            };
            var deserializer = new AvroDeserializer<GenericRecord>(schemaRegistryClient, deserConfig);

            var obj = new GenericRecord((RecordSchema) Avro.Schema.Parse(schemaStr1));
            obj.Add("fieldToDelete", "bye");

            Headers headers = new Headers();
            var bytes = await serializer.SerializeAsync(obj, new SerializationContext(MessageComponentType.Value, testTopic, headers));

            store[schemaStr2] = 2;
            subjectStore["topic-value"] = new List<RegisteredSchema> { schema1, schema2 };
            var result = await deserializer.DeserializeAsync(bytes, false, new SerializationContext(MessageComponentType.Value, testTopic, headers));

            Assert.Equal(result["newOptionalField"], "optional");
        }

        [Fact]
        public async Task GenericRecordCELCondition()
        {
            var schemaStr = User._SCHEMA.ToString();
            var schema = new RegisteredSchema("topic-value", 1, 1, schemaStr, SchemaType.Avro, null);
            schema.RuleSet = new RuleSet(new List<Rule>(),
                new List<Rule>
                {
                    new Rule("testCEL", RuleKind.Condition, RuleMode.Write, "CEL", null, null,
                        "message.name == 'awesome'", null, null, false)
                }
            );
            store[schemaStr] = 1;
            subjectStore["topic-value"] = new List<RegisteredSchema> { schema };
            var config = new AvroSerializerConfig
            {
                AutoRegisterSchemas = false,
                UseLatestVersion = true
            };
            var serializer = new AvroSerializer<GenericRecord>(schemaRegistryClient, config);
            var deserializer = new AvroDeserializer<GenericRecord>(schemaRegistryClient, null);

            var user = new GenericRecord((RecordSchema) User._SCHEMA);
            user.Add("name", "awesome");
            user.Add("favorite_number", 100);
            user.Add("favorite_color", "blue");

            Headers headers = new Headers();
            var bytes = await serializer.SerializeAsync(user, new SerializationContext(MessageComponentType.Value, testTopic, headers));
            var result = await deserializer.DeserializeAsync(bytes, false, new SerializationContext(MessageComponentType.Value, testTopic, headers));

            Assert.Equal("awesome", result["name"]);
            Assert.Equal(user["favorite_color"], result["favorite_color"]);
            Assert.Equal(user["favorite_number"], result["favorite_number"]);
        }

        [Fact]
        public async Task GenericRecordCELConditionLogicalType()
        {
            var uuid = "550e8400-e29b-41d4-a716-446655440000";
            var schemaStr = "{\"type\":\"record\",\"name\":\"UserWithPic\",\"namespace\":\"Confluent.Kafka.Examples.AvroSpecific" +
                    "\",\"fields\":[{\"name\":\"name\",\"type\":{\"type\":\"string\",\"logicalType\":\"uuid\"}},{\"name\":\"favorite_number\"," +
                    "\"type\":[\"int\",\"null\"]},{\"name\":\"favorite_color\",\"type\":[\"string\",\"null\"]}," +
                    "{\"name\":\"picture\",\"type\":[\"null\",\"bytes\"],\"default\":null}]}";

            var schema = new RegisteredSchema("topic-value", 1, 1, schemaStr, SchemaType.Avro, null);
            schema.RuleSet = new RuleSet(new List<Rule>(),
                new List<Rule>
                {
                    new Rule("testCEL", RuleKind.Condition, RuleMode.Write, "CEL", null, null, 
                        "message.name == '" + uuid + "'", null, null, false)
                }
            );
            store[schemaStr] = 1;
            subjectStore["topic-value"] = new List<RegisteredSchema> { schema }; 
            var config = new AvroSerializerConfig
            {
                AutoRegisterSchemas = false,
                UseLatestVersion = true
            };
            var serializer = new AvroSerializer<GenericRecord>(schemaRegistryClient, config);
            var deserializer = new AvroDeserializer<GenericRecord>(schemaRegistryClient, null);

            var user = new GenericRecord((RecordSchema) Avro.Schema.Parse(schemaStr));
            user.Add("name", uuid);
            user.Add("favorite_number", 100);
            user.Add("favorite_color", "blue");

            Headers headers = new Headers();
            var bytes = await serializer.SerializeAsync(user, new SerializationContext(MessageComponentType.Value, testTopic, headers));
            var result = await deserializer.DeserializeAsync(bytes, false, new SerializationContext(MessageComponentType.Value, testTopic, headers));

            Assert.Equal(new Guid(uuid), result["name"]);
            Assert.Equal(user["favorite_color"], result["favorite_color"]);
            Assert.Equal(user["favorite_number"], result["favorite_number"]);
        }

        [Fact]
        public async Task GenericRecordCELConditionFail()
        {
            var schemaStr = User._SCHEMA.ToString();
            var schema = new RegisteredSchema("topic-value", 1, 1, schemaStr, SchemaType.Avro, null);
            schema.RuleSet = new RuleSet(new List<Rule>(),
                new List<Rule>
                {
                    new Rule("testCEL", RuleKind.Condition, RuleMode.Write, "CEL", null, null, 
                        "message.name != 'awesome'", null, null, false)
                }
            );
            store[schemaStr] = 1;
            subjectStore["topic-value"] = new List<RegisteredSchema> { schema }; 
            var config = new AvroSerializerConfig
            {
                AutoRegisterSchemas = false,
                UseLatestVersion = true
            };
            var serializer = new AvroSerializer<GenericRecord>(schemaRegistryClient, config);

            var user = new GenericRecord((RecordSchema) User._SCHEMA);
            user.Add("name", "awesome");
            user.Add("favorite_number", 100);
            user.Add("favorite_color", "blue");

            Headers headers = new Headers();
            await Assert.ThrowsAnyAsync<Exception>(() => serializer.SerializeAsync(user, new SerializationContext(MessageComponentType.Value, testTopic, headers)));
        }

        [Fact]
        public async Task GenericRecordCELReadConditionFail()
        {
            var schemaStr = User._SCHEMA.ToString();
            var subject = $"{testTopic}-value";
            var schema = new RegisteredSchema(subject, 1, 1, schemaStr, SchemaType.Avro, null);
            schema.RuleSet = new RuleSet(new List<Rule>(),
                new List<Rule>
                {
                    new Rule("readName", RuleKind.Condition, RuleMode.Read, "CEL", null, null,
                        "message.name != 'awesome'", null, "ERROR", false)
                }
            );
            store[schemaStr] = 1;
            subjectStore[subject] = new List<RegisteredSchema> { schema };
            var serializer = new AvroSerializer<GenericRecord>(schemaRegistryClient, new AvroSerializerConfig
            {
                AutoRegisterSchemas = false,
                UseLatestVersion = true
            });
            var deserializer = new AvroDeserializer<GenericRecord>(schemaRegistryClient);
            var user = new GenericRecord((RecordSchema) User._SCHEMA);
            user.Add("name", "awesome");
            user.Add("favorite_number", 100);
            user.Add("favorite_color", "blue");
            var context = new SerializationContext(MessageComponentType.Value, testTopic, new Headers());
            var bytes = await serializer.SerializeAsync(user, context);

            var failure = await Assert.ThrowsAsync<System.Runtime.Serialization.SerializationException>(
                () => deserializer.DeserializeAsync(bytes, false, context));
            Assert.IsType<RuleConditionException>(failure.InnerException);
        }

        [Fact]
        public async Task GenericRecordCELConditionEmail()
        {
            var schemaStr = User._SCHEMA.ToString();
            var schema = new RegisteredSchema("topic-value", 1, 1, schemaStr, SchemaType.Avro, null);
            schema.RuleSet = new RuleSet(new List<Rule>(),
                new List<Rule>
                {
                    new Rule("testCEL", RuleKind.Condition, RuleMode.Write, "CEL", null, null,
                        "message.name.isEmail()", null, null, false)
                }
            );
            store[schemaStr] = 1;
            subjectStore["topic-value"] = new List<RegisteredSchema> { schema };
            var config = new AvroSerializerConfig
            {
                AutoRegisterSchemas = false,
                UseLatestVersion = true
            };
            var serializer = new AvroSerializer<GenericRecord>(schemaRegistryClient, config);
            var deserializer = new AvroDeserializer<GenericRecord>(schemaRegistryClient, null);

            var user = new GenericRecord((RecordSchema) User._SCHEMA);
            user.Add("name", "bob@confluent.com");
            user.Add("favorite_number", 100);
            user.Add("favorite_color", "blue");

            Headers headers = new Headers();
            var bytes = await serializer.SerializeAsync(user, new SerializationContext(MessageComponentType.Value, testTopic, headers));
            var result = await deserializer.DeserializeAsync(bytes, false, new SerializationContext(MessageComponentType.Value, testTopic, headers));

            Assert.Equal("bob@confluent.com", result["name"]);
            Assert.Equal(user["favorite_color"], result["favorite_color"]);
            Assert.Equal(user["favorite_number"], result["favorite_number"]);
        }

        [Fact]
        public async Task GenericRecordCELConditionEmailFail()
        {
            var schemaStr = User._SCHEMA.ToString();
            var schema = new RegisteredSchema("topic-value", 1, 1, schemaStr, SchemaType.Avro, null);
            schema.RuleSet = new RuleSet(new List<Rule>(),
                new List<Rule>
                {
                    new Rule("testCEL", RuleKind.Condition, RuleMode.Write, "CEL", null, null,
                        "message.name.isEmail()", null, null, false)
                }
            );
            store[schemaStr] = 1;
            subjectStore["topic-value"] = new List<RegisteredSchema> { schema };
            var config = new AvroSerializerConfig
            {
                AutoRegisterSchemas = false,
                UseLatestVersion = true
            };
            var serializer = new AvroSerializer<GenericRecord>(schemaRegistryClient, config);

            var user = new GenericRecord((RecordSchema) User._SCHEMA);
            user.Add("name", "awesome");
            user.Add("favorite_number", 100);
            user.Add("favorite_color", "blue");

            Headers headers = new Headers();
            await Assert.ThrowsAnyAsync<Exception>(() => serializer.SerializeAsync(user, new SerializationContext(MessageComponentType.Value, testTopic, headers)));
        }

        [Fact]
        public async Task GenericRecordCELFieldTransform()
        {
            var schemaStr = User._SCHEMA.ToString();
            var schema = new RegisteredSchema("topic-value", 1, 1, schemaStr, SchemaType.Avro, null);
            schema.RuleSet = new RuleSet(new List<Rule>(),
                new List<Rule>
                {
                    new Rule("testCEL", RuleKind.Transform, RuleMode.Write, "CEL_FIELD", null, null, 
                        "typeName == 'STRING' ; value + '-suffix'", null, null, false)
                }
            );
            store[schemaStr] = 1;
            subjectStore["topic-value"] = new List<RegisteredSchema> { schema }; 
            var config = new AvroSerializerConfig
            {
                AutoRegisterSchemas = false,
                UseLatestVersion = true
            };
            var serializer = new AvroSerializer<GenericRecord>(schemaRegistryClient, config);
            var deserializer = new AvroDeserializer<GenericRecord>(schemaRegistryClient, null);

            var user = new GenericRecord((RecordSchema) User._SCHEMA);
            user.Add("name", "awesome");
            user.Add("favorite_number", 100);
            user.Add("favorite_color", "blue");

            Headers headers = new Headers();
            var bytes = await serializer.SerializeAsync(user, new SerializationContext(MessageComponentType.Value, testTopic, headers));
            var result = await deserializer.DeserializeAsync(bytes, false, new SerializationContext(MessageComponentType.Value, testTopic, headers));

            Assert.Equal("awesome-suffix", result["name"]);
            Assert.Equal("blue-suffix", result["favorite_color"]);
            Assert.Equal(user["favorite_number"], result["favorite_number"]);
        }

        [Fact]
        public async Task GenericRecordCELFieldCondition()
        {
            var schemaStr = User._SCHEMA.ToString();
            var schema = new RegisteredSchema("topic-value", 1, 1, schemaStr, SchemaType.Avro, null);
            schema.RuleSet = new RuleSet(new List<Rule>(),
                new List<Rule>
                {
                    new Rule("testCEL", RuleKind.Condition, RuleMode.Write, "CEL_FIELD", null, null, 
                        "name == 'name' ; value == 'awesome'", null, null, false)
                }
            );
            store[schemaStr] = 1;
            subjectStore["topic-value"] = new List<RegisteredSchema> { schema }; 
            var config = new AvroSerializerConfig
            {
                AutoRegisterSchemas = false,
                UseLatestVersion = true
            };
            var serializer = new AvroSerializer<GenericRecord>(schemaRegistryClient, config);
            var deserializer = new AvroDeserializer<GenericRecord>(schemaRegistryClient, null);

            var user = new GenericRecord((RecordSchema) User._SCHEMA);
            user.Add("name", "awesome");
            user.Add("favorite_number", 100);
            user.Add("favorite_color", "blue");

            Headers headers = new Headers();
            var bytes = await serializer.SerializeAsync(user, new SerializationContext(MessageComponentType.Value, testTopic, headers));
            var result = await deserializer.DeserializeAsync(bytes, false, new SerializationContext(MessageComponentType.Value, testTopic, headers));

            Assert.Equal("awesome", result["name"]);
            Assert.Equal(user["favorite_color"], result["favorite_color"]);
            Assert.Equal(user["favorite_number"], result["favorite_number"]);
        }

        [Fact]
        public async Task GenericRecordCELFieldConditionFail()
        {
            var schemaStr = User._SCHEMA.ToString();
            var schema = new RegisteredSchema("topic-value", 1, 1, schemaStr, SchemaType.Avro, null);
            schema.RuleSet = new RuleSet(new List<Rule>(),
                new List<Rule>
                {
                    new Rule("testCEL", RuleKind.Condition, RuleMode.Write, "CEL_FIELD", null, null, 
                        "name == 'name' ; value != 'awesome'", null, null, false)
                }
            );
            store[schemaStr] = 1;
            subjectStore["topic-value"] = new List<RegisteredSchema> { schema }; 
            var config = new AvroSerializerConfig
            {
                AutoRegisterSchemas = false,
                UseLatestVersion = true
            };
            var serializer = new AvroSerializer<GenericRecord>(schemaRegistryClient, config);

            var user = new GenericRecord((RecordSchema) User._SCHEMA);
            user.Add("name", "awesome");
            user.Add("favorite_number", 100);
            user.Add("favorite_color", "blue");

            Headers headers = new Headers();
            await Assert.ThrowsAnyAsync<Exception>(() => serializer.SerializeAsync(user, new SerializationContext(MessageComponentType.Value, testTopic, headers)));
        }

        [Fact]
        public async Task GenericRecordFieldEncryption()
        {
            var schemaStr = "{\"type\":\"record\",\"name\":\"UserWithPic\",\"namespace\":\"Confluent.Kafka.Examples.AvroSpecific" +
                    "\",\"fields\":[{\"name\":\"name\",\"type\":\"string\"},{\"name\":\"favorite_number\"," +
                    "\"type\":[\"int\",\"null\"]},{\"name\":\"favorite_color\",\"type\":[\"string\",\"null\"]}," +
                    "{\"name\":\"picture\",\"type\":[\"null\",\"bytes\"],\"default\":null}]}";

            var schema = new RegisteredSchema("topic-value", 1, 1, schemaStr, SchemaType.Avro, null);
            schema.Metadata = new Metadata(new Dictionary<string, ISet<string>>
                {
                    ["Confluent.Kafka.Examples.AvroSpecific.UserWithPic.name"] = new HashSet<string> { "PII" },
                    ["Confluent.Kafka.Examples.AvroSpecific.UserWithPic.picture"] = new HashSet<string> { "PII" }

                }, new Dictionary<string, string>(), new HashSet<string>()
            );
            schema.RuleSet = new RuleSet(new List<Rule>(),
                new List<Rule>
                {
                    new Rule("encryptPII", RuleKind.Transform, RuleMode.WriteRead, "ENCRYPT", new HashSet<string>
                    {
                        "PII"
                    }, new Dictionary<string, string>
                    {
                        ["encrypt.kek.name"] = "kek1",
                        ["encrypt.kms.type"] = "local-kms",
                        ["encrypt.kms.key.id"] = "mykey"
                    })
                }
            );
            store[schemaStr] = 1;
            subjectStore["topic-value"] = new List<RegisteredSchema> { schema };
            var config = new AvroSerializerConfig
            {
                AutoRegisterSchemas = false,
                UseLatestVersion = true
            };
            config.Set("rules.secret", "mysecret");
            RuleRegistry ruleRegistry = new RuleRegistry();
            IRuleExecutor ruleExecutor = new FieldEncryptionExecutor(dekRegistryClient, clock);
            ruleRegistry.RegisterExecutor(ruleExecutor);
            var serializer = new AvroSerializer<GenericRecord>(schemaRegistryClient, config, ruleRegistry);
            var deserializer = new AvroDeserializer<GenericRecord>(schemaRegistryClient, null, ruleRegistry);

            var pic = new byte[] { 1, 2, 3 };
            var user = new GenericRecord((RecordSchema) UserWithPic._SCHEMA);
            user.Add("name", "awesome");
            user.Add("favorite_number", 100);
            user.Add("favorite_color", "blue");
            user.Add("picture", pic);

            Headers headers = new Headers();
            var bytes = await serializer.SerializeAsync(user, new SerializationContext(MessageComponentType.Value, testTopic, headers));
            var result = await deserializer.DeserializeAsync(bytes, false, new SerializationContext(MessageComponentType.Value, testTopic, headers));

            Assert.Equal("awesome", result["name"]);
            Assert.Equal(user["favorite_color"], result["favorite_color"]);
            Assert.Equal(user["favorite_number"], result["favorite_number"]);
            Assert.True(pic.SequenceEqual((byte[])result["picture"]));
        }

        private const string VariantRecordSchema =
            "{\"type\":\"record\",\"name\":\"confluent.type.Variant\",\"logicalType\":\"variant\"," +
            "\"fields\":[{\"name\":\"metadata\",\"type\":\"bytes\"},{\"name\":\"value\",\"type\":\"bytes\"}]}";

        // The same encoding without the logical type, to read what was written as plain bytes.
        private const string RawVariantRecordSchema =
            "{\"type\":\"record\",\"name\":\"RawVariant\"," +
            "\"fields\":[{\"name\":\"metadata\",\"type\":\"bytes\"},{\"name\":\"value\",\"type\":\"bytes\"}]}";

        // A null tag gives a rule with no tags, which applies to every field.
        private static Rule EncryptRule(string tag) =>
            new Rule("encryptPII", RuleKind.Transform, RuleMode.WriteRead, "ENCRYPT",
                tag == null ? null : new HashSet<string> { tag }, new Dictionary<string, string>
            {
                ["encrypt.kek.name"] = "kek1",
                ["encrypt.kms.type"] = "local-kms",
                ["encrypt.kms.key.id"] = "mykey"
            });

        private static string VariantUserSchema(string payloadType) =>
            "{\"type\":\"record\",\"name\":\"User\",\"namespace\":\"example.avro\",\"fields\":[" +
            "{\"name\":\"payload\",\"confluent:tags\":[\"PII\"],\"type\":" + payloadType + "}]}";

        /// <summary>
        ///     Writes the payload into a field tagged PII under an ENCRYPT rule for the given tag,
        ///     returning the bytes written and a deserializer to read them.
        /// </summary>
        private async Task<(byte[], AvroDeserializer<GenericRecord>)> WriteVariantPayload(string payloadType,
            object payload, string ruleTag)
        {
            var schemaStr = VariantUserSchema(payloadType);
            var schema = new RegisteredSchema("topic-value", 1, 1, schemaStr, SchemaType.Avro, null);
            schema.RuleSet = new RuleSet(new List<Rule>(), new List<Rule> { EncryptRule(ruleTag) });
            store[schemaStr] = 1;
            subjectStore["topic-value"] = new List<RegisteredSchema> { schema };
            var config = new AvroSerializerConfig
            {
                AutoRegisterSchemas = false,
                UseLatestVersion = true
            };
            config.Set("rules.secret", "mysecret");
            RuleRegistry ruleRegistry = new RuleRegistry();
            IRuleExecutor ruleExecutor = new FieldEncryptionExecutor(dekRegistryClient, clock);
            ruleRegistry.RegisterExecutor(ruleExecutor);
            var serializer = new AvroSerializer<GenericRecord>(schemaRegistryClient, config, ruleRegistry);
            var deserializer = new AvroDeserializer<GenericRecord>(schemaRegistryClient, null, ruleRegistry);

            var user = new GenericRecord((RecordSchema)Avro.Schema.Parse(schemaStr));
            user.Add("payload", payload);
            var bytes = await serializer.SerializeAsync(user, new SerializationContext(MessageComponentType.Value, testTopic, new Headers()));
            return (bytes, deserializer);
        }

        /// <summary>As <see cref="WriteVariantPayload" />, returning the payload read back too.</summary>
        private async Task<(byte[], object)> SerializeVariantPayload(string payloadType, object payload,
            string ruleTag)
        {
            var (bytes, deserializer) = await WriteVariantPayload(payloadType, payload, ruleTag);
            var result = await deserializer.DeserializeAsync(bytes, false, new SerializationContext(MessageComponentType.Value, testTopic, new Headers()));
            return (bytes, result["payload"]);
        }

        /// <summary>The payload as written, read against the plain record.</summary>
        private static object ReadRawPayload(string rawPayloadType, byte[] bytes)
        {
            var rawSchema = Avro.Schema.Parse(
                "{\"type\":\"record\",\"name\":\"RawUser\",\"fields\":[{\"name\":\"payload\",\"type\":" + rawPayloadType + "}]}");
            var reader = new GenericDatumReader<GenericRecord>(rawSchema, rawSchema);
            var avroBytes = new SchemaId(SchemaType.Avro).FromBytes(bytes).ToArray();
            return reader.Read(null, new BinaryDecoder(new MemoryStream(avroBytes)))["payload"];
        }

        private static void AssertEncrypted(Variant expected, object raw)
        {
            var record = Assert.IsType<GenericRecord>(raw);
            Assert.False(expected.MetadataBytes.SequenceEqual((byte[])record["metadata"]));
            Assert.False(expected.StandaloneValueBytes.SequenceEqual((byte[])record["value"]));
        }

        private static void AssertSameVariant(Variant expected, object actual)
        {
            var variant = Assert.IsType<Variant>(actual);
            Assert.Equal(expected.MetadataBytes, variant.MetadataBytes);
            Assert.Equal(expected.StandaloneValueBytes, variant.StandaloneValueBytes);
        }

        [Fact]
        public async Task GenericRecordFieldEncryptionVariant()
        {
            var variant = Variant.ParseJson("{\"ssn\":\"123-45-6789\"}");
            var (bytes, result) = await SerializeVariantPayload(VariantRecordSchema, variant, "PII");
            AssertEncrypted(variant, ReadRawPayload(RawVariantRecordSchema, bytes));
            AssertSameVariant(variant, result);
        }

        [Fact]
        public async Task GenericRecordFieldEncryptionVariantInUnion()
        {
            var variant = Variant.ParseJson("{\"ssn\":\"123-45-6789\"}");
            var (bytes, result) = await SerializeVariantPayload(
                "[\"null\",\"string\"," + VariantRecordSchema + "]", variant, "PII");
            AssertEncrypted(variant, ReadRawPayload("[\"null\",\"string\"," + RawVariantRecordSchema + "]", bytes));
            AssertSameVariant(variant, result);
        }

        [Fact]
        public async Task GenericRecordFieldEncryptionVariantArray()
        {
            var variants = new List<Variant>
            {
                Variant.ParseJson("{\"ssn\":\"123-45-6789\"}"),
                Variant.ParseJson("\"secret\"")
            };
            var (bytes, result) = await SerializeVariantPayload(
                "{\"type\":\"array\",\"items\":" + VariantRecordSchema + "}", variants, "PII");
            var raw = (IList)ReadRawPayload("{\"type\":\"array\",\"items\":" + RawVariantRecordSchema + "}", bytes);
            var read = (IList)result;
            Assert.Equal(2, raw.Count);
            Assert.Equal(2, read.Count);
            for (int i = 0; i < variants.Count; i++)
            {
                AssertEncrypted(variants[i], raw[i]);
                AssertSameVariant(variants[i], read[i]);
            }
        }

        [Fact]
        public async Task GenericRecordFieldEncryptionVariantMap()
        {
            var variants = new Dictionary<string, Variant>
            {
                ["a"] = Variant.ParseJson("{\"ssn\":\"123-45-6789\"}"),
                ["b"] = Variant.ParseJson("\"secret\"")
            };
            var (bytes, result) = await SerializeVariantPayload(
                "{\"type\":\"map\",\"values\":" + VariantRecordSchema + "}", variants, "PII");
            var raw = (IDictionary)ReadRawPayload("{\"type\":\"map\",\"values\":" + RawVariantRecordSchema + "}", bytes);
            var read = (IDictionary)result;
            Assert.Equal(2, raw.Count);
            Assert.Equal(2, read.Count);
            foreach (var entry in variants)
            {
                AssertEncrypted(entry.Value, raw[entry.Key]);
                AssertSameVariant(entry.Value, read[entry.Key]);
            }
        }

        [Fact]
        public async Task GenericRecordFieldEncryptionInvalidVariant()
        {
            // Metadata version 0 is not a valid variant, and still is not once decrypted
            var invalid = new VariantBytes(new byte[] { 0, 0, 0 }, new byte[] { 0 });
            var (bytes, deserializer) = await WriteVariantPayload(VariantRecordSchema, invalid, "PII");
            var e = await Assert.ThrowsAnyAsync<Exception>(() => deserializer.DeserializeAsync(bytes, false,
                new SerializationContext(MessageComponentType.Value, testTopic, new Headers())));
            var messages = new List<string>();
            for (Exception cause = e; cause != null; cause = cause.InnerException)
            {
                Assert.False(cause is RuleConditionException);
                messages.Add(cause.GetType().Name + ": " + cause.Message);
            }
            Assert.Contains("VariantException: unsupported variant metadata version: 0", messages);
        }

        [Fact]
        public async Task GenericRecordFieldEncryptionVariantTwoRules()
        {
            // Two ENCRYPT rules on one variant: after the outer layer is decrypted the bytes are still
            // ciphertext, and only the last rule's output is a variant. Repeated, as the ciphertext is random.
            var schemaStr = "{\"type\":\"record\",\"name\":\"User\",\"namespace\":\"example.avro\",\"fields\":[" +
                "{\"name\":\"payload\",\"confluent:tags\":[\"PII\",\"PII2\"],\"type\":" + VariantRecordSchema + "}]}";
            Rule Encrypt(string name, string tag) => new Rule(name, RuleKind.Transform, RuleMode.WriteRead, "ENCRYPT",
                new HashSet<string> { tag }, new Dictionary<string, string>
                {
                    ["encrypt.kek.name"] = "kek1",
                    ["encrypt.kms.type"] = "local-kms",
                    ["encrypt.kms.key.id"] = "mykey"
                });
            var schema = new RegisteredSchema("topic-value", 1, 1, schemaStr, SchemaType.Avro, null);
            schema.RuleSet = new RuleSet(new List<Rule>(),
                new List<Rule> { Encrypt("encryptPII", "PII"), Encrypt("encryptPII2", "PII2") });
            store[schemaStr] = 1;
            subjectStore["topic-value"] = new List<RegisteredSchema> { schema };
            var config = new AvroSerializerConfig { AutoRegisterSchemas = false, UseLatestVersion = true };
            config.Set("rules.secret", "mysecret");
            RuleRegistry ruleRegistry = new RuleRegistry();
            ruleRegistry.RegisterExecutor(new FieldEncryptionExecutor(dekRegistryClient, clock));
            var serializer = new AvroSerializer<GenericRecord>(schemaRegistryClient, config, ruleRegistry);
            var deserializer = new AvroDeserializer<GenericRecord>(schemaRegistryClient, null, ruleRegistry);
            var recordSchema = (RecordSchema)Avro.Schema.Parse(schemaStr);
            var context = new SerializationContext(MessageComponentType.Value, testTopic, new Headers());

            for (int i = 0; i < 30; i++)
            {
                var variant = Variant.ParseJson("{\"ssn\":\"123-45-6789\"}");
                var user = new GenericRecord(recordSchema);
                user.Add("payload", variant);
                var bytes = await serializer.SerializeAsync(user, context);
                AssertEncrypted(variant, ReadRawPayload(RawVariantRecordSchema, bytes));
                var result = await deserializer.DeserializeAsync(bytes, false, context);
                AssertSameVariant(variant, result["payload"]);
            }
        }

        [Fact]
        public async Task GenericRecordFieldEncryptionVariantWithMigration()
        {
            var rule1To2 = "$merge([$sift($, function($v, $k) {$k != 'name'}), {'full_name': $.'name'}])";
            var rule2To1 = "$merge([$sift($, function($v, $k) {$k != 'full_name'}), {'name': $.'full_name'}])";
            string UserSchema(string nameField) =>
                "{\"type\":\"record\",\"name\":\"User\",\"namespace\":\"example.avro\",\"fields\":[" +
                "{\"name\":\"" + nameField + "\",\"type\":\"string\"}," +
                "{\"name\":\"payload\",\"confluent:tags\":[\"PII\"],\"type\":" + VariantRecordSchema + "}]}";

            var schemaStr = UserSchema("name");
            var schema = new RegisteredSchema("topic-value", 1, 1, schemaStr, SchemaType.Avro, null);
            schema.Metadata = new Metadata(null,
                new Dictionary<string, string> { { "application.version", "1" } }, new HashSet<string>());
            schema.RuleSet = new RuleSet(new List<Rule>(), new List<Rule> { EncryptRule("PII") });
            var newSchemaStr = UserSchema("full_name");
            var newSchema = new RegisteredSchema("topic-value", 2, 2, newSchemaStr, SchemaType.Avro, null);
            newSchema.Metadata = new Metadata(null,
                new Dictionary<string, string> { { "application.version", "2" } }, new HashSet<string>());
            newSchema.RuleSet = new RuleSet(
                new List<Rule>
                {
                    new Rule("upgrade", RuleKind.Transform, RuleMode.Upgrade, "JSONATA", null,
                        null, rule1To2, null, null, false),
                    new Rule("downgrade", RuleKind.Transform, RuleMode.Downgrade, "JSONATA", null,
                        null, rule2To1, null, null, false)
                },
                new List<Rule> { EncryptRule("PII") });
            store[schemaStr] = 1;
            store[newSchemaStr] = 2;
            subjectStore["topic-value"] = new List<RegisteredSchema> { schema, newSchema };

            // Separate executors: the serializer and the deserializer each configure their own.
            RuleRegistry NewRuleRegistry()
            {
                RuleRegistry ruleRegistry = new RuleRegistry();
                ruleRegistry.RegisterExecutor(new FieldEncryptionExecutor(dekRegistryClient, clock));
                ruleRegistry.RegisterExecutor(new JsonataExecutor());
                return ruleRegistry;
            }
            var config = new AvroSerializerConfig
            {
                AutoRegisterSchemas = false,
                UseLatestVersion = false,
                UseLatestWithMetadata = new Dictionary<string, string> { { "application.version", "1" } }
            };
            config.Set("rules.secret", "mysecret");
            var serializer = new AvroSerializer<GenericRecord>(schemaRegistryClient, config, NewRuleRegistry());
            var deserConfig = new AvroDeserializerConfig
            {
                UseLatestVersion = false,
                UseLatestWithMetadata = new Dictionary<string, string> { { "application.version", "2" } }
            };
            deserConfig.Set("rules.secret", "mysecret");
            var deserializer = new AvroDeserializer<GenericRecord>(schemaRegistryClient, deserConfig, NewRuleRegistry());

            var variant = Variant.ParseJson("{\"ssn\":\"123-45-6789\"}");
            var user = new GenericRecord((RecordSchema)Avro.Schema.Parse(schemaStr));
            user.Add("name", "awesome");
            user.Add("payload", variant);

            Headers headers = new Headers();
            var bytes = await serializer.SerializeAsync(user, new SerializationContext(MessageComponentType.Value, testTopic, headers));
            var rawUser = Avro.Schema.Parse(
                "{\"type\":\"record\",\"name\":\"RawUser\",\"fields\":[{\"name\":\"name\",\"type\":\"string\"}," +
                "{\"name\":\"payload\",\"type\":" + RawVariantRecordSchema + "}]}");
            var raw = new GenericDatumReader<GenericRecord>(rawUser, rawUser).Read(null,
                new BinaryDecoder(new MemoryStream(new SchemaId(SchemaType.Avro).FromBytes(bytes).ToArray())));
            AssertEncrypted(variant, raw["payload"]);

            // Read as version 2: decoded, upgraded by the migration rule, then decrypted.
            var result = await deserializer.DeserializeAsync(bytes, false, new SerializationContext(MessageComponentType.Value, testTopic, headers));
            Assert.Equal("awesome", result["full_name"]);
            AssertSameVariant(variant, result["payload"]);
        }

        /// <summary>Specific serdes for VariantHolder against a registered schema with the given tags and rules.</summary>
        private (AvroSerializer<VariantHolder>, AvroDeserializer<VariantHolder>) VariantHolderSerdes(
            string taggedField, RuleSet ruleSet)
        {
            var schemaStr = VariantHolder._SCHEMA.ToString();
            var schema = new RegisteredSchema("topic-value", 1, 1, schemaStr, SchemaType.Avro, null);
            schema.Metadata = new Metadata(new Dictionary<string, ISet<string>>
                {
                    ["Confluent.Kafka.Examples.AvroSpecific.VariantHolder." + taggedField] = new HashSet<string> { "PII" }
                }, new Dictionary<string, string>(), new HashSet<string>()
            );
            schema.RuleSet = ruleSet;
            store[schemaStr] = 1;
            subjectStore["topic-value"] = new List<RegisteredSchema> { schema };
            var config = new AvroSerializerConfig
            {
                AutoRegisterSchemas = false,
                UseLatestVersion = true
            };
            config.Set("rules.secret", "mysecret");
            RuleRegistry ruleRegistry = new RuleRegistry();
            ruleRegistry.RegisterExecutor(new FieldEncryptionExecutor(dekRegistryClient, clock));
            return (new AvroSerializer<VariantHolder>(schemaRegistryClient, config, ruleRegistry),
                new AvroDeserializer<VariantHolder>(schemaRegistryClient, null, ruleRegistry));
        }

        [Fact]
        public async Task SpecificRecordFieldEncryptionVariantFails()
        {
            // A specific record's Variant property cannot hold the encrypted bytes, so the write fails
            var (serializer, _) = VariantHolderSerdes("data",
                new RuleSet(new List<Rule>(), new List<Rule> { EncryptRule("PII") }));
            var variant = Variant.ParseJson("{\"ssn\":\"123-45-6789\"}");
            var holder = new VariantHolder { name = "awesome", data = variant };

            var e = await Assert.ThrowsAnyAsync<Exception>(() => serializer.SerializeAsync(holder,
                new SerializationContext(MessageComponentType.Value, testTopic, new Headers())));
            // Only the type is checked: the message names the types on CoreCLR but not on Mono
            Assert.IsType<InvalidCastException>(e);
            Assert.Same(variant, holder.data);
        }

        // Apache.Avro's specific writer encodes the variant's base record as a specific record and
        // refuses the GenericRecord the logical type gives it, so a VariantHolder is never written.
        private const string SpecificVariantWriteError = "Record object is not derived from ISpecificRecord in field data";

        [Fact]
        public async Task SpecificRecordFieldEncryptionNextToVariantCannotBeWritten()
        {
            var (serializer, _) = VariantHolderSerdes("name",
                new RuleSet(new List<Rule>(), new List<Rule> { EncryptRule("PII") }));
            var holder = new VariantHolder { name = "awesome", data = Variant.ParseJson("{\"ssn\":\"123-45-6789\"}") };

            var e = await Assert.ThrowsAsync<AvroException>(() => serializer.SerializeAsync(holder,
                new SerializationContext(MessageComponentType.Value, testTopic, new Headers())));
            Assert.Equal(SpecificVariantWriteError, e.Message);
        }

        [Fact]
        public async Task SpecificRecordVariantNoRulesCannotBeWritten()
        {
            var serializer = new AvroSerializer<VariantHolder>(schemaRegistryClient);
            var holder = new VariantHolder { name = "awesome", data = Variant.ParseJson("{\"ssn\":\"123-45-6789\"}") };

            var e = await Assert.ThrowsAsync<AvroException>(() => serializer.SerializeAsync(holder,
                new SerializationContext(MessageComponentType.Value, testTopic)));
            Assert.Equal(SpecificVariantWriteError, e.Message);
        }

        [Fact]
        public async Task GenericRecordFieldEncryptionUntaggedVariant()
        {
            var variant = Variant.ParseJson("{\"ssn\":\"123-45-6789\"}");
            var (bytes, result) = await SerializeVariantPayload(VariantRecordSchema, variant, null);
            AssertEncrypted(variant, ReadRawPayload(RawVariantRecordSchema, bytes));
            AssertSameVariant(variant, result);
        }

        [Fact]
        public async Task GenericRecordFieldEncryptionUntaggedVariantInUnion()
        {
            var variant = Variant.ParseJson("{\"ssn\":\"123-45-6789\"}");
            var (bytes, result) = await SerializeVariantPayload(
                "[\"null\",\"string\"," + VariantRecordSchema + "]", variant, null);
            AssertEncrypted(variant, ReadRawPayload("[\"null\",\"string\"," + RawVariantRecordSchema + "]", bytes));
            AssertSameVariant(variant, result);
        }

        [Fact]
        public async Task GenericRecordFieldEncryptionUntaggedVariantArray()
        {
            var variants = new List<Variant>
            {
                Variant.ParseJson("{\"ssn\":\"123-45-6789\"}"),
                Variant.ParseJson("\"secret\"")
            };
            var (bytes, result) = await SerializeVariantPayload(
                "{\"type\":\"array\",\"items\":" + VariantRecordSchema + "}", variants, null);
            var raw = (IList)ReadRawPayload("{\"type\":\"array\",\"items\":" + RawVariantRecordSchema + "}", bytes);
            var read = (IList)result;
            Assert.Equal(2, raw.Count);
            Assert.Equal(2, read.Count);
            for (int i = 0; i < variants.Count; i++)
            {
                AssertEncrypted(variants[i], raw[i]);
                AssertSameVariant(variants[i], read[i]);
            }
        }

        [Fact]
        public async Task GenericRecordFieldEncryptionUntaggedVariantMap()
        {
            var variants = new Dictionary<string, Variant>
            {
                ["a"] = Variant.ParseJson("{\"ssn\":\"123-45-6789\"}"),
                ["b"] = Variant.ParseJson("\"secret\"")
            };
            var (bytes, result) = await SerializeVariantPayload(
                "{\"type\":\"map\",\"values\":" + VariantRecordSchema + "}", variants, null);
            var raw = (IDictionary)ReadRawPayload("{\"type\":\"map\",\"values\":" + RawVariantRecordSchema + "}", bytes);
            var read = (IDictionary)result;
            Assert.Equal(2, raw.Count);
            Assert.Equal(2, read.Count);
            foreach (var entry in variants)
            {
                AssertEncrypted(entry.Value, raw[entry.Key]);
                AssertSameVariant(entry.Value, read[entry.Key]);
            }
        }

        private const string NestedVariantListSchema =
            "{\"type\":\"array\",\"items\":{\"type\":\"array\",\"items\":" + VariantRecordSchema + "}}";

        [Fact]
        public async Task GenericRecordFieldEncryptionNestedVariantListOtherTag()
        {
            // A typed nested list is written even though the rule matches nothing
            var variant = Variant.ParseJson("{\"ssn\":\"123-45-6789\"}");
            var nested = new List<List<Variant>> { new List<Variant> { variant } };
            var (bytes, result) = await SerializeVariantPayload(NestedVariantListSchema, nested, "PII2");
            var raw = (IList)ReadRawPayload("{\"type\":\"array\",\"items\":{\"type\":\"array\",\"items\":" + RawVariantRecordSchema + "}}", bytes);
            var rawVariant = (GenericRecord)((IList)raw[0])[0];
            Assert.Equal(variant.MetadataBytes, (byte[])rawVariant["metadata"]);
            AssertSameVariant(variant, ((IList)((IList)result)[0])[0]);
        }

        [Fact]
        public async Task GenericRecordFieldEncryptionNestedVariantList()
        {
            var variant = Variant.ParseJson("{\"ssn\":\"123-45-6789\"}");
            var nested = new List<List<Variant>> { new List<Variant> { variant } };
            var (bytes, result) = await SerializeVariantPayload(NestedVariantListSchema, nested, "PII");
            var raw = (IList)ReadRawPayload("{\"type\":\"array\",\"items\":{\"type\":\"array\",\"items\":" + RawVariantRecordSchema + "}}", bytes);
            AssertEncrypted(variant, ((IList)raw[0])[0]);
            AssertSameVariant(variant, ((IList)((IList)result)[0])[0]);
        }

        [Fact]
        public async Task GenericRecordFieldEncryptionVariantOtherTag()
        {
            // No rule matches the field, so the variant is written and read as without one.
            var variant = Variant.ParseJson("{\"ssn\":\"123-45-6789\"}");
            var (bytes, result) = await SerializeVariantPayload(VariantRecordSchema, variant, "PII2");
            var raw = Assert.IsType<GenericRecord>(ReadRawPayload(RawVariantRecordSchema, bytes));
            Assert.Equal(variant.MetadataBytes, (byte[])raw["metadata"]);
            Assert.Equal(variant.StandaloneValueBytes, (byte[])raw["value"]);
            AssertSameVariant(variant, result);
        }

        [Fact]
        public async Task GenericRecordPayloadEncryption()
        {
            var schemaStr = "{\"type\":\"record\",\"name\":\"UserWithPic\",\"namespace\":\"Confluent.Kafka.Examples.AvroSpecific" +
                    "\",\"fields\":[{\"name\":\"name\",\"type\":\"string\"},{\"name\":\"favorite_number\"," +
                    "\"type\":[\"int\",\"null\"]},{\"name\":\"favorite_color\",\"type\":[\"string\",\"null\"]}," +
                    "{\"name\":\"picture\",\"type\":[\"null\",\"bytes\"],\"default\":null}]}";

            var schema = new RegisteredSchema("topic-value", 1, 1, schemaStr, SchemaType.Avro, null);
            schema.Metadata = new Metadata(new Dictionary<string, ISet<string>>
                {
                    ["Confluent.Kafka.Examples.AvroSpecific.UserWithPic.name"] = new HashSet<string> { "PII" },
                    ["Confluent.Kafka.Examples.AvroSpecific.UserWithPic.picture"] = new HashSet<string> { "PII" }

                }, new Dictionary<string, string>(), new HashSet<string>()
            );
            schema.RuleSet = new RuleSet(new List<Rule>(), new List<Rule>(),
                new List<Rule>
                {
                    new Rule("encryptPII", RuleKind.Transform, RuleMode.WriteRead, "ENCRYPT_PAYLOAD", new HashSet<string>
                    {
                        "PII"
                    }, new Dictionary<string, string>
                    {
                        ["encrypt.kek.name"] = "kek1",
                        ["encrypt.kms.type"] = "local-kms",
                        ["encrypt.kms.key.id"] = "mykey"
                    })
                }
            );
            store[schemaStr] = 1;
            subjectStore["topic-value"] = new List<RegisteredSchema> { schema };
            var config = new AvroSerializerConfig
            {
                AutoRegisterSchemas = false,
                UseLatestVersion = true
            };
            config.Set("rules.secret", "mysecret");
            RuleRegistry ruleRegistry = new RuleRegistry();
            IRuleExecutor ruleExecutor = new EncryptionExecutor(dekRegistryClient, clock);
            ruleRegistry.RegisterExecutor(ruleExecutor);
            var serializer = new AvroSerializer<GenericRecord>(schemaRegistryClient, config, ruleRegistry);
            var deserializer = new AvroDeserializer<GenericRecord>(schemaRegistryClient, null, ruleRegistry);

            var pic = new byte[] { 1, 2, 3 };
            var user = new GenericRecord((RecordSchema) UserWithPic._SCHEMA);
            user.Add("name", "awesome");
            user.Add("favorite_number", 100);
            user.Add("favorite_color", "blue");
            user.Add("picture", pic);

            Headers headers = new Headers();
            var bytes = await serializer.SerializeAsync(user, new SerializationContext(MessageComponentType.Value, testTopic, headers));
            var result = await deserializer.DeserializeAsync(bytes, false, new SerializationContext(MessageComponentType.Value, testTopic, headers));

            Assert.Equal("awesome", result["name"]);
            Assert.Equal(user["favorite_color"], result["favorite_color"]);
            Assert.Equal(user["favorite_number"], result["favorite_number"]);
            Assert.True(pic.SequenceEqual((byte[])result["picture"]));
        }

        [Fact]
        public async Task GenericRecordFieldEncryptionF1Preserialized()
        {
            var schemaStr = "{\"type\":\"record\",\"name\":\"myrecord\"," +
                            "\"fields\":[{\"name\":\"f1\",\"type\":\"string\"}]}";

            var schema = new RegisteredSchema("topic-value", 1, 1, schemaStr, SchemaType.Avro, null);
            schema.Metadata = new Metadata(new Dictionary<string, ISet<string>>
                {
                    ["myrecord.f1"] = new HashSet<string> { "PII" },

                }, new Dictionary<string, string>(), new HashSet<string>()
            );
            schema.RuleSet = new RuleSet(new List<Rule>(),
                new List<Rule>
                {
                    new Rule("encryptPII", RuleKind.Transform, RuleMode.WriteRead, "ENCRYPT", new HashSet<string>
                    {
                        "PII"
                    }, new Dictionary<string, string>
                    {
                        ["encrypt.kek.name"] = "kek1",
                        ["encrypt.kms.type"] = "local-kms",
                        ["encrypt.kms.key.id"] = "mykey"
                    })
                }
            );
            store[schemaStr] = 1;
            subjectStore["topic-value"] = new List<RegisteredSchema> { schema };
            var config = new AvroDeserializerConfig
            {
            };
            config.Set("rules.secret", "mysecret");
            RuleRegistry ruleRegistry = new RuleRegistry();
            IRuleExecutor ruleExecutor = new FieldEncryptionExecutor(dekRegistryClient, clock);
            ruleRegistry.RegisterExecutor(ruleExecutor);
            var deserializer = new AvroDeserializer<GenericRecord>(schemaRegistryClient, config, ruleRegistry);

            kekStore[new KekId("kek1", false)] =
                new RegisteredKek()
                {
                    Name = "kek1",
                    KmsType = "local-kms",
                    KmsKeyId = "mykey",
                };
            dekStore[new DekId("kek1", "topic-value", 1, DekFormat.AES256_GCM, false)] =
                new RegisteredDek()
                {
                    Subject = "topic-value",
                    Version = 1,
                    Algorithm = DekFormat.AES256_GCM,
                    EncryptedKeyMaterial =
                        "07V2ndh02DA73p+dTybwZFm7DKQSZN1tEwQh+FoX1DZLk4Yj2LLu4omYjp/84tAg3BYlkfGSz+zZacJHIE4=",
                };
            Headers headers = new Headers();
            byte[] bytes = new byte[]{0, 0, 0, 0, 1, 104, 122, 103, 121, 47, 106, 70, 78, 77, 86, 47, 101, 70, 105, 108, 97, 72, 114, 77, 121, 101, 66, 103, 100, 97, 86, 122, 114, 82, 48, 117, 100, 71, 101, 111, 116, 87, 56, 99, 65, 47, 74, 97, 108, 55, 117, 107, 114, 43, 77, 47, 121, 122};
            var result = await deserializer.DeserializeAsync(bytes, false, new SerializationContext(MessageComponentType.Value, testTopic, headers));

            Assert.Equal("hello world", result["f1"]);
        }

        [Fact]
        public async Task GenericRecordFieldEncryptionDeterministicF1Preserialized()
        {
            var schemaStr = "{\"type\":\"record\",\"name\":\"myrecord\"," +
                            "\"fields\":[{\"name\":\"f1\",\"type\":\"string\"}]}";

            var schema = new RegisteredSchema("topic-value", 1, 1, schemaStr, SchemaType.Avro, null);
            schema.Metadata = new Metadata(new Dictionary<string, ISet<string>>
                {
                    ["myrecord.f1"] = new HashSet<string> { "PII" },

                }, new Dictionary<string, string>(), new HashSet<string>()
            );
            schema.RuleSet = new RuleSet(new List<Rule>(),
                new List<Rule>
                {
                    new Rule("encryptPII", RuleKind.Transform, RuleMode.WriteRead, "ENCRYPT", new HashSet<string>
                    {
                        "PII"
                    }, new Dictionary<string, string>
                    {
                        ["encrypt.kek.name"] = "kek1",
                        ["encrypt.kms.type"] = "local-kms",
                        ["encrypt.kms.key.id"] = "mykey",
                        ["encrypt.dek.algorithm"] = "AES256_SIV",
                    })
                }
            );
            store[schemaStr] = 1;
            subjectStore["topic-value"] = new List<RegisteredSchema> { schema };
            var config = new AvroDeserializerConfig
            {
            };
            config.Set("rules.secret", "mysecret");
            RuleRegistry ruleRegistry = new RuleRegistry();
            IRuleExecutor ruleExecutor = new FieldEncryptionExecutor(dekRegistryClient, clock);
            ruleRegistry.RegisterExecutor(ruleExecutor);
            var deserializer = new AvroDeserializer<GenericRecord>(schemaRegistryClient, config, ruleRegistry);

            kekStore[new KekId("kek1", false)] =
                new RegisteredKek()
                {
                    Name = "kek1",
                    KmsType = "local-kms",
                    KmsKeyId = "mykey",
                };
            dekStore[new DekId("kek1", "topic-value", 1, DekFormat.AES256_SIV, false)] =
                new RegisteredDek()
                {
                    Subject = "topic-value",
                    Version = 1,
                    Algorithm = DekFormat.AES256_SIV,
                    EncryptedKeyMaterial =
                        "YSx3DTlAHrmpoDChquJMifmPntBzxgRVdMzgYL82rgWBKn7aUSnG+WIu9ozBNS3y2vXd++mBtK07w4/W/G6w0da39X9hfOVZsGnkSvry/QRht84V8yz3dqKxGMOK5A==",
                };
            Headers headers = new Headers();
            byte[] bytes = new byte[]{0, 0, 0, 0, 1, 72, 68, 54, 89, 116, 120, 114, 108, 66, 110, 107, 84, 87, 87, 57, 78, 54, 86, 98, 107, 51, 73, 73, 110, 106, 87, 72, 56, 49, 120, 109, 89, 104, 51, 107, 52, 100};
            var result = await deserializer.DeserializeAsync(bytes, false, new SerializationContext(MessageComponentType.Value, testTopic, headers));

            Assert.Equal("hello world", result["f1"]);
        }

        [Fact]
        public async Task GenericRecordFieldEncryptionDekRotationF1Preserialized()
        {
            var schemaStr = "{\"type\":\"record\",\"name\":\"myrecord\"," +
                            "\"fields\":[{\"name\":\"f1\",\"type\":\"string\"}]}";

            var schema = new RegisteredSchema("topic-value", 1, 1, schemaStr, SchemaType.Avro, null);
            schema.Metadata = new Metadata(new Dictionary<string, ISet<string>>
                {
                    ["myrecord.f1"] = new HashSet<string> { "PII" },

                }, new Dictionary<string, string>(), new HashSet<string>()
            );
            schema.RuleSet = new RuleSet(new List<Rule>(),
                new List<Rule>
                {
                    new Rule("encryptPII", RuleKind.Transform, RuleMode.WriteRead, "ENCRYPT", new HashSet<string>
                    {
                        "PII"
                    }, new Dictionary<string, string>
                    {
                        ["encrypt.kek.name"] = "kek1",
                        ["encrypt.kms.type"] = "local-kms",
                        ["encrypt.kms.key.id"] = "mykey",
                        ["encrypt.dek.expiry.days"] = "1"
                    })
                }
            );
            store[schemaStr] = 1;
            subjectStore["topic-value"] = new List<RegisteredSchema> { schema };
            var config = new AvroDeserializerConfig
            {
            };
            config.Set("rules.secret", "mysecret");
            RuleRegistry ruleRegistry = new RuleRegistry();
            IRuleExecutor ruleExecutor = new FieldEncryptionExecutor(dekRegistryClient, clock);
            ruleRegistry.RegisterExecutor(ruleExecutor);
            var deserializer = new AvroDeserializer<GenericRecord>(schemaRegistryClient, config, ruleRegistry);

            kekStore[new KekId("kek1", false)] =
                new RegisteredKek()
                {
                    Name = "kek1",
                    KmsType = "local-kms",
                    KmsKeyId = "mykey",
                };
            dekStore[new DekId("kek1", "topic-value", 1, DekFormat.AES256_GCM, false)] =
                new RegisteredDek()
                {
                    Subject = "topic-value",
                    Version = 1,
                    Algorithm = DekFormat.AES256_GCM,
                    EncryptedKeyMaterial =
                        "W/v6hOQYq1idVAcs1pPWz9UUONMVZW4IrglTnG88TsWjeCjxmtRQ4VaNe/I5dCfm2zyY9Cu0nqdvqImtUk4=",
                };
            Headers headers = new Headers();
            byte[] bytes = new byte[]{0, 0, 0, 0, 1, 120, 65, 65, 65, 65, 65, 65, 71, 52, 72, 73, 54, 98, 49, 110, 88, 80, 88, 113, 76, 121, 71, 56, 99, 73, 73, 51, 53, 78, 72, 81, 115, 101, 113, 113, 85, 67, 100, 43, 73, 101, 76, 101, 70, 86, 65, 101, 78, 112, 83, 83, 51, 102, 120, 80, 110, 74, 51, 50, 65, 61};
            var result = await deserializer.DeserializeAsync(bytes, false, new SerializationContext(MessageComponentType.Value, testTopic, headers));

            Assert.Equal("hello world", result["f1"]);
        }

        [Fact]
        public async Task GenericRecordJSONataWithCEL()
        {
            var rule1To2 = "$merge([$sift($, function($v, $k) {$k != 'name'}), {'full_name': $.'name'}])";

            var schemaStr = User._SCHEMA.ToString();
            var schema = new RegisteredSchema("topic-value", 1, 1, schemaStr, SchemaType.Avro, null);
            schema.Metadata = new Metadata(null, new Dictionary<string, string>
                {
                    { "application.version", "1"}

                }, new HashSet<string>()
            );
            store[schemaStr] = 1;
            var config1 = new AvroSerializerConfig
            {
                AutoRegisterSchemas = false,
                UseLatestVersion = false,
                UseLatestWithMetadata = new Dictionary<string, string>{ { "application.version", "1"} }
            };
            var serializer1 = new AvroSerializer<GenericRecord>(schemaRegistryClient, config1);

            var user = new GenericRecord((RecordSchema) User._SCHEMA);
            user.Add("name", "awesome");
            user.Add("favorite_number", 100);
            user.Add("favorite_color", "blue");

            var newSchemaStr = NewUser._SCHEMA.ToString();
            var newSchema = new RegisteredSchema("topic-value", 2, 2, newSchemaStr, SchemaType.Avro, null);
            newSchema.Metadata = new Metadata(null, new Dictionary<string, string>
                {
                    { "application.version", "2"}

                }, new HashSet<string>()
            );
            newSchema.RuleSet = new RuleSet(
                new List<Rule>
                {
                    new Rule("myRule1", RuleKind.Transform, RuleMode.Upgrade, "JSONATA", null,
                        null, rule1To2, null, null, false)
                }, new List<Rule>
                {
                    new Rule("myRule2", RuleKind.Transform, RuleMode.Read, "CEL_FIELD", null,
                        null, "name == 'full_name' ; value + '-suffix'", null, null, false)
                }
            );
            var deserConfig2 = new AvroDeserializerConfig
            {
                UseLatestVersion = false,
                UseLatestWithMetadata = new Dictionary<string, string>{ { "application.version", "2"} }
            };
            var deserializer2 = new AvroDeserializer<GenericRecord>(schemaRegistryClient, deserConfig2);

            store[schemaStr] = 1;
            store[newSchemaStr] = 2;
            subjectStore["topic-value"] = new List<RegisteredSchema> { schema, newSchema };

            Headers headers = new Headers();
            var bytes = await serializer1.SerializeAsync(user, new SerializationContext(MessageComponentType.Value, testTopic, headers));

            var result2 = await deserializer2.DeserializeAsync(bytes, false, new SerializationContext(MessageComponentType.Value, testTopic, headers));

            Assert.Equal("awesome-suffix", result2["full_name"]);
            Assert.Equal(user["favorite_color"], result2["favorite_color"]);
            Assert.Equal(user["favorite_number"], result2["favorite_number"]);
        }

        [Fact]
        public async Task GenericRecordJSONataFullyCompatible()
        {
            var rule1To2 = "$merge([$sift($, function($v, $k) {$k != 'name'}), {'full_name': $.'name'}])";
            var rule2To1 = "$merge([$sift($, function($v, $k) {$k != 'full_name'}), {'name': $.'full_name'}])";
            var rule2To3 = "$merge([$sift($, function($v, $k) {$k != 'full_name'}), {'title': $.'full_name'}])";
            var rule3To2 = "$merge([$sift($, function($v, $k) {$k != 'title'}), {'full_name': $.'title'}])";

            var schemaStr = User._SCHEMA.ToString();
            var schema = new RegisteredSchema("topic-value", 1, 1, schemaStr, SchemaType.Avro, null);
            schema.Metadata = new Metadata(null, new Dictionary<string, string>
                {
                    { "application.version", "1"}
                    
                }, new HashSet<string>()
            );
            store[schemaStr] = 1;
            var config1 = new AvroSerializerConfig
            {
                AutoRegisterSchemas = false,
                UseLatestVersion = false,
                UseLatestWithMetadata = new Dictionary<string, string>{ { "application.version", "1"} }
            };
            var deserConfig1 = new AvroDeserializerConfig
            {
                UseLatestVersion = false,
                UseLatestWithMetadata = new Dictionary<string, string>{ { "application.version", "1"} }
            };
            var serializer1 = new AvroSerializer<GenericRecord>(schemaRegistryClient, config1);
            var deserializer1 = new AvroDeserializer<GenericRecord>(schemaRegistryClient, deserConfig1);

            var user = new GenericRecord((RecordSchema) User._SCHEMA);
            user.Add("name", "awesome");
            user.Add("favorite_number", 100);
            user.Add("favorite_color", "blue");

            var newSchemaStr = NewUser._SCHEMA.ToString();
            var newSchema = new RegisteredSchema("topic-value", 2, 2, newSchemaStr, SchemaType.Avro, null);
            newSchema.Metadata = new Metadata(null, new Dictionary<string, string>
                {
                    { "application.version", "2"}
                    
                }, new HashSet<string>()
            );
            newSchema.RuleSet = new RuleSet(
                new List<Rule>
                {
                    new Rule("myRule1", RuleKind.Transform, RuleMode.Upgrade, "JSONATA", null, 
                        null, rule1To2, null, null, false),
                    new Rule("myRule2", RuleKind.Transform, RuleMode.Downgrade, "JSONATA", null, 
                        null, rule2To1, null, null, false)
                }, new List<Rule>()
            );
            var config2 = new AvroSerializerConfig
            {
                AutoRegisterSchemas = false,
                UseLatestVersion = false,
                UseLatestWithMetadata = new Dictionary<string, string>{ { "application.version", "2"} }
            };
            var deserConfig2 = new AvroDeserializerConfig
            {
                UseLatestVersion = false,
                UseLatestWithMetadata = new Dictionary<string, string>{ { "application.version", "2"} }
            };
            var serializer2 = new AvroSerializer<GenericRecord>(schemaRegistryClient, config2);
            var deserializer2 = new AvroDeserializer<GenericRecord>(schemaRegistryClient, deserConfig2);

            var newUser = new GenericRecord((RecordSchema) NewUser._SCHEMA);
            newUser.Add("full_name", "awesome");
            newUser.Add("favorite_number", 100);
            newUser.Add("favorite_color", "blue");

            var newerSchemaStr = NewerUser._SCHEMA.ToString();
            var newerSchema = new RegisteredSchema("topic-value", 3, 3, newerSchemaStr, SchemaType.Avro, null);
            newerSchema.Metadata = new Metadata(null, new Dictionary<string, string>
                {
                    { "application.version", "3"}
                    
                }, new HashSet<string>()
            );
            newerSchema.RuleSet = new RuleSet(
                new List<Rule>
                {
                    new Rule("myRule1", RuleKind.Transform, RuleMode.Upgrade, "JSONATA", null, 
                        null, rule2To3, null, null, false),
                    new Rule("myRule2", RuleKind.Transform, RuleMode.Downgrade, "JSONATA", null, 
                        null, rule3To2, null, null, false)
                }, new List<Rule>()
            );
            var config3 = new AvroSerializerConfig
            {
                AutoRegisterSchemas = false,
                UseLatestVersion = false,
                UseLatestWithMetadata = new Dictionary<string, string>{ { "application.version", "3"} }
            };
            var deserConfig3 = new AvroDeserializerConfig
            {
                UseLatestVersion = false,
                UseLatestWithMetadata = new Dictionary<string, string>{ { "application.version", "3"} }
            };
            var serializer3 = new AvroSerializer<GenericRecord>(schemaRegistryClient, config3);
            var deserializer3 = new AvroDeserializer<GenericRecord>(schemaRegistryClient, deserConfig3);

            var newerUser = new GenericRecord((RecordSchema) NewerUser._SCHEMA);
            newerUser.Add("title", "awesome");
            newerUser.Add("favorite_number", 100);
            newerUser.Add("favorite_color", "blue");

            store[schemaStr] = 1;
            store[newSchemaStr] = 2;
            store[newerSchemaStr] = 3;
            subjectStore["topic-value"] = new List<RegisteredSchema> { schema, newSchema, newerSchema }; 

            Headers headers = new Headers();
            var bytes = await serializer1.SerializeAsync(user, new SerializationContext(MessageComponentType.Value, testTopic, headers));
            await GenericRecordDeserializeAllVersions(deserializer1, deserializer2, deserializer3, bytes, headers, user);
            
            bytes = await serializer2.SerializeAsync(newUser, new SerializationContext(MessageComponentType.Value, testTopic, headers));
            await GenericRecordDeserializeAllVersions(deserializer1, deserializer2, deserializer3, bytes, headers, user);
            
            bytes = await serializer3.SerializeAsync(newerUser, new SerializationContext(MessageComponentType.Value, testTopic, headers));
            await GenericRecordDeserializeAllVersions(deserializer1, deserializer2, deserializer3, bytes, headers, user);
        }

        private async Task GenericRecordDeserializeAllVersions(AvroDeserializer<GenericRecord> deserializer1, 
            AvroDeserializer<GenericRecord> deserializer2, AvroDeserializer<GenericRecord> deserializer3, 
            byte[] bytes, Headers headers, GenericRecord user)
        {
            var result1 = await deserializer1.DeserializeAsync(bytes, false, new SerializationContext(MessageComponentType.Value, testTopic, headers));
            var result2 = await deserializer2.DeserializeAsync(bytes, false, new SerializationContext(MessageComponentType.Value, testTopic, headers));
            var result3 = await deserializer3.DeserializeAsync(bytes, false, new SerializationContext(MessageComponentType.Value, testTopic, headers));

            Assert.Equal("awesome", result1["name"]);
            Assert.Equal(user["favorite_color"], result1["favorite_color"]);
            Assert.Equal(user["favorite_number"], result1["favorite_number"]);

            Assert.Equal("awesome", result2["full_name"]);
            Assert.Equal(user["favorite_color"], result2["favorite_color"]);
            Assert.Equal(user["favorite_number"], result2["favorite_number"]);

            Assert.Equal("awesome", result3["title"]);
            Assert.Equal(user["favorite_color"], result3["favorite_color"]);
            Assert.Equal(user["favorite_number"], result3["favorite_number"]);
        }

        [Fact]
        public async Task NullISpecificRecord()
        {
            var serializer = new AvroSerializer<User>(schemaRegistryClient);
            var deserializer = new AvroDeserializer<User>(schemaRegistryClient);

            var bytes = await serializer.SerializeAsync(null, new SerializationContext(MessageComponentType.Value, testTopic));
            var result = await deserializer.DeserializeAsync(bytes, isNull: true, new SerializationContext(MessageComponentType.Value, testTopic));

            Assert.Null(bytes);
            Assert.Null(result);
        }

        [Fact]
        public async Task NullGenericRecord()
        {
            var serializer = new AvroSerializer<GenericRecord>(schemaRegistryClient);
            var deserializer = new AvroDeserializer<GenericRecord>(schemaRegistryClient);

            var bytes = await serializer.SerializeAsync(null, new SerializationContext(MessageComponentType.Value, testTopic));
            var result = await deserializer.DeserializeAsync(bytes, isNull: true, new SerializationContext(MessageComponentType.Value, testTopic));

            Assert.Null(bytes);
            Assert.Null(result);
        }

        [Fact]
        public async Task NullString()
        {
            var serializer = new AvroSerializer<string>(schemaRegistryClient);
            var deserializer = new AvroDeserializer<string>(schemaRegistryClient);

            var bytes = await serializer.SerializeAsync(null, new SerializationContext(MessageComponentType.Value, testTopic));
            var result = await deserializer.DeserializeAsync(bytes, isNull: true, new SerializationContext(MessageComponentType.Value, testTopic));

            Assert.Null(bytes);
            Assert.Null(result);
        }

        [Fact]
        public async Task NullInt()
        {
            var deserializer = new AvroDeserializer<int>(schemaRegistryClient);

            var exception = await Assert.ThrowsAsync<InvalidOperationException>(() => deserializer.DeserializeAsync(ReadOnlyMemory<byte>.Empty, isNull: true, new SerializationContext(MessageComponentType.Value, testTopic)));

            Assert.Equal("Cannot deserialize null to a Value Type", exception.Message);
        }

        [Fact]
        public async Task Multiple_ISpecificRecords()
        {
            var serializer = new AvroSerializer<ISpecificRecord>(schemaRegistryClient);
            var deserializerUser = new AvroDeserializer<User>(schemaRegistryClient);
            var deserializerCar = new AvroDeserializer<Car>(schemaRegistryClient);

            var user = new User
            {
                favorite_color = "blue",
                favorite_number = 100,
                name = "awesome"
            };

            var car = new Car
            {
                color = "blue",
                name = "great_brand"
            };

            var bytesUser = await serializer.SerializeAsync(user, new SerializationContext(MessageComponentType.Value, testTopic));
            var resultUser = await deserializerUser.DeserializeAsync(bytesUser, false, new SerializationContext(MessageComponentType.Value, testTopic)) as User;

            Assert.NotNull(resultUser);
            Assert.Equal(user.name, resultUser.name);
            Assert.Equal(user.favorite_color, resultUser.favorite_color);
            Assert.Equal(user.favorite_number, resultUser.favorite_number);

            var bytesCar = await serializer.SerializeAsync(car, new SerializationContext(MessageComponentType.Value, testTopic));
            var resultCar = await deserializerCar.DeserializeAsync(bytesCar, false, new SerializationContext(MessageComponentType.Value, testTopic)) as Car;

            Assert.NotNull(resultCar);
            Assert.Equal(car.name, resultCar.name);
            Assert.Equal(car.color, resultCar.color);
        }

        [Fact]
        public async Task Poco_Serialize()
        {
            var serializer = new AvroSerializer<Dictionary<string, string>>(schemaRegistryClient);
            await Assert.ThrowsAsync<InvalidOperationException>(() => serializer.SerializeAsync(new Dictionary<string, string> { { "cat", "dog" } }, new SerializationContext(MessageComponentType.Key, testTopic)));
        }

        [Fact]
        public async Task Poco_Deserialize()
        {
            var deserializer = new AvroDeserializer<Dictionary<string, string>>(schemaRegistryClient);
            await Assert.ThrowsAsync<InvalidOperationException>(() => deserializer.DeserializeAsync(new System.ReadOnlyMemory<byte>(new byte[] { 1, 2, 3 }), false, new SerializationContext(MessageComponentType.Key, testTopic)));
        }

        [Fact]
        public async Task Incompatible()
        {
            var avroSerializer = new AvroSerializer<string>(schemaRegistryClient);
            var avroDeserializer = new AvroDeserializer<int>(schemaRegistryClient);
            var bytes = await avroSerializer.SerializeAsync("hello world", new SerializationContext(MessageComponentType.Value, testTopic));
            await Assert.ThrowsAnyAsync<Exception>(() => avroDeserializer.DeserializeAsync(bytes, false, new SerializationContext(MessageComponentType.Value, testTopic)));
        }

        /// <summary>
        /// Test a case when .NET data class name and / or namespace do not match the schema name and / or namespace.
        /// </summary>
        [Fact]
        public async Task ISpecificRecord_SchemaTypeMismatch()
        {
            var serializer = new AvroSerializer<User2>(schemaRegistryClient);
            var deserializer = new AvroDeserializer<User2>(schemaRegistryClient);

            var user = new User2
            {
                favorite_color = "blue",
                favorite_number = 100,
                name = "awesome"
            };

            var bytes = await serializer.SerializeAsync(user, new SerializationContext(MessageComponentType.Value, testTopic));
            var result = await deserializer.DeserializeAsync(bytes, false, new SerializationContext(MessageComponentType.Value, testTopic));

            Assert.Equal(user.name, result.name);
            Assert.Equal(user.favorite_color, result.favorite_color);
            Assert.Equal(user.favorite_number, result.favorite_number);
        }
    }
}
