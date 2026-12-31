// Copyright 2020 Confluent Inc.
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

// ConstructValueSubjectName is still used a an internal implementation detail.
#pragma warning disable CS0618

using System;
using System.Threading;
using System.Threading.Tasks;
using Xunit;
using System.Collections.Generic;
using System.Linq;
using System.Reflection;
using Confluent.Kafka;
using Confluent.Kafka.Examples.Protobuf;
using Confluent.SchemaRegistry.Encryption;
using Example;
using Google.Protobuf;
using Parity;
using Variantcontainers;
using PbVariant = Confluent.SchemaRegistry.Serdes.Protobuf.Variant;
using SrVariant = Confluent.SchemaRegistry.Variant;


namespace Confluent.SchemaRegistry.Serdes.UnitTests
{
    public class ProtobufSerializeDeserializeTests : BaseSerializeDeserializeTests
    {
        public ProtobufSerializeDeserializeTests() : base()
        {
        }

        [Fact]
        public void ParseSchema()
        {
            string schema = @"syntax = ""proto3"";
            package io.confluent.kafka.serializers.protobuf.test;

            import ""ref.proto"";
            import ""confluent/meta.proto"";

            message ReferrerMessage {

                string root_id = 1 [(confluent.field_meta) = { doc: ""PII"" }];
                ReferencedMessage ref = 2 [(confluent.field_meta).doc = ""PII""];

            }";

            string import = @"syntax = ""proto3"";
            package io.confluent.kafka.serializers.protobuf.test;

            message ReferencedMessage {
                string ref_id = 1;
                bool is_active = 2;
            }
            ";

            IDictionary<string, string> imports = new Dictionary<string, string>();
            imports["ref.proto"] = import;
            imports["confluent/meta.proto"] = "doesn't matter, will be overwritten anyway";

            var fds = ProtobufUtils.Parse(schema, imports);
            Assert.Equal(4, fds.Files.Count);

            var fileNames = fds.Files.Select(s => s.Name).ToHashSet();
            Assert.Contains("__root.proto", fileNames);
            Assert.Contains("ref.proto", fileNames);
            Assert.Contains("confluent/meta.proto", fileNames);
            Assert.Contains("google/protobuf/descriptor.proto", fileNames);

            var rootFile = fds.Files.First(s => s.Name == "__root.proto");
            Assert.Single(rootFile.MessageTypes);
            Assert.Equal("ReferrerMessage", rootFile.MessageTypes.First().Name);
        }

        [Fact]
        public void FindMessageByNameFindsNonFirstMessage()
        {
            // Regression test: FindMessageByName used to return after checking
            // only the first candidate at each level (file or nested type),
            // so a message other than the first one in the schema could never
            // be found.
            string schema = @"syntax = ""proto3"";
            package io.confluent.kafka.serializers.protobuf.test;

            message FirstMessage {
                string first_field = 1;
            }

            message SecondMessage {
                string second_field = 1;
            }";

            var fds = ProtobufUtils.Parse(schema, new Dictionary<string, string>());

            var method = typeof(ProtobufUtils).GetMethod(
                "FindMessageByName", BindingFlags.NonPublic | BindingFlags.Static);
            Assert.NotNull(method);

            var result = method.Invoke(null, new object[]
            {
                fds, ".io.confluent.kafka.serializers.protobuf.test.SecondMessage"
            });

            Assert.NotNull(result);
            var nameProperty = result.GetType().GetProperty("Name");
            Assert.NotNull(nameProperty);
            Assert.Equal("SecondMessage", (string)nameProperty.GetValue(result));
        }

        [Fact]
        public async Task Null()
        {
            var protoSerializer = new ProtobufSerializer<UInt32Value>(schemaRegistryClient);
            var protoDeserializer = new ProtobufDeserializer<UInt32Value>(schemaRegistryClient);

            var bytes = await protoSerializer.SerializeAsync(null, new SerializationContext(MessageComponentType.Value, testTopic));
            Assert.Null(bytes);
            Assert.Null(await protoDeserializer.DeserializeAsync(bytes, true, new SerializationContext(MessageComponentType.Value, testTopic)));
        }

        [Fact]
        public async Task UInt32SerDe()
        {
            var protoSerializer = new ProtobufSerializer<UInt32Value>(schemaRegistryClient);
            var protoDeserializer = new ProtobufDeserializer<UInt32Value>();

            var v = new UInt32Value { Value = 1234 };
            var bytes = await protoSerializer.SerializeAsync(v, new SerializationContext(MessageComponentType.Value, testTopic));
            Assert.Equal(v.Value, (await protoDeserializer.DeserializeAsync(bytes, false, new SerializationContext(MessageComponentType.Value, testTopic))).Value);
        }

        [Fact]
        public async Task WithGuidInHeader()
        {
            string schemaStr = @"syntax = ""proto3"";
            import ""confluent/meta.proto"";

            package example;

            message Person {
                string favorite_color = 1;
                int32 favorite_number = 2;
                string name = 3;
                oneof pii_oneof {
                    int32 oneof_int32 = 4;
                    string oneof_string = 5;
                }
            }";
            var nullGuid = "00000000-0000-0000-0000-000000000000";
            var schema = new RegisteredSchema("topic-value", 1, 1, nullGuid, schemaStr, SchemaType.Protobuf, null);
            store[schemaStr] = 1;
            subjectStore["topic-value"] = new List<RegisteredSchema> { schema };

            var config = new ProtobufSerializerConfig
            {
                AutoRegisterSchemas = false,
                UseLatestVersion = true,
                SchemaIdStrategy = SchemaIdSerializerStrategy.Header
            };
            var serializer = new ProtobufSerializer<Person>(schemaRegistryClient, config);
            var deserializer = new ProtobufDeserializer<Person>(schemaRegistryClient, null);

            var user = new Person
            {
                FavoriteColor = "blue",
                FavoriteNumber = 100,
                Name = "awesome",
                OneofString = "oneof"
            };

            Headers headers = new Headers();
            var bytes = await serializer.SerializeAsync(user, new SerializationContext(MessageComponentType.Value, testTopic, headers));
            var result = await deserializer.DeserializeAsync(bytes, false, new SerializationContext(MessageComponentType.Value, testTopic, headers));

            Assert.Equal("awesome", result.Name);
            Assert.Equal(user.FavoriteColor, result.FavoriteColor);
            Assert.Equal(user.FavoriteNumber, result.FavoriteNumber);
        }

        [Fact]
        public async Task CELCondition()
        {
            string schemaStr = @"syntax = ""proto3"";
            import ""confluent/meta.proto"";

            package example;

            message Person {
                string favorite_color = 1;
                int32 favorite_number = 2;
                string name = 3;
                oneof pii_oneof {
                    int32 oneof_int32 = 4;
                    string oneof_string = 5;
                }
            }";
            var schema = new RegisteredSchema("topic-value", 1, 1, schemaStr, SchemaType.Protobuf, null);
            schema.RuleSet = new RuleSet(new List<Rule>(),
                new List<Rule>
                {
                    new Rule("testCEL", RuleKind.Condition, RuleMode.Write, "CEL", null, null,
                        "message.name == 'awesome'", null, null, false)
                }
            );
            store[schemaStr] = 1;
            subjectStore["topic-value"] = new List<RegisteredSchema> { schema };
            var config = new ProtobufSerializerConfig
            {
                AutoRegisterSchemas = false,
                UseLatestVersion = true
            };
            var serializer = new ProtobufSerializer<Person>(schemaRegistryClient, config);
            var deserializer = new ProtobufDeserializer<Person>(schemaRegistryClient, null);

            var user = new Person
            {
                FavoriteColor = "blue",
                FavoriteNumber = 100,
                Name = "awesome",
                OneofString = "oneof"
            };

            Headers headers = new Headers();
            var bytes = await serializer.SerializeAsync(user, new SerializationContext(MessageComponentType.Value, testTopic, headers));
            var result = await deserializer.DeserializeAsync(bytes, false, new SerializationContext(MessageComponentType.Value, testTopic, headers));

            Assert.Equal("awesome", result.Name);
            Assert.Equal(user.FavoriteColor, result.FavoriteColor);
            Assert.Equal(user.FavoriteNumber, result.FavoriteNumber);
        }

        [Fact]
        public async Task CELConditionFail()
        {
            string schemaStr = @"syntax = ""proto3"";
            import ""confluent/meta.proto"";

            package example;

            message Person {
                string favorite_color = 1;
                int32 favorite_number = 2;
                string name = 3;
                oneof pii_oneof {
                    int32 oneof_int32 = 4;
                    string oneof_string = 5;
                }
            }";
            var schema = new RegisteredSchema("topic-value", 1, 1, schemaStr, SchemaType.Protobuf, null);
            schema.RuleSet = new RuleSet(new List<Rule>(),
                new List<Rule>
                {
                    new Rule("testCEL", RuleKind.Condition, RuleMode.Write, "CEL", null, null,
                        "message.name != 'awesome'", null, null, false)
                }
            );
            store[schemaStr] = 1;
            subjectStore["topic-value"] = new List<RegisteredSchema> { schema };
            var config = new ProtobufSerializerConfig
            {
                AutoRegisterSchemas = false,
                UseLatestVersion = true
            };
            var serializer = new ProtobufSerializer<Person>(schemaRegistryClient, config);

            var user = new Person
            {
                FavoriteColor = "blue",
                FavoriteNumber = 100,
                Name = "awesome",
                OneofString = "oneof"
            };

            Headers headers = new Headers();
            var failure = await Assert.ThrowsAsync<System.Runtime.Serialization.SerializationException>(
                () => serializer.SerializeAsync(user, new SerializationContext(MessageComponentType.Value, testTopic, headers)));
            Assert.IsType<RuleConditionException>(failure.InnerException);
        }

        [Fact]
        public async Task CELFieldTransform()
        {
            string schemaStr = @"syntax = ""proto3"";
            import ""confluent/meta.proto"";

            package example;

            message Person {
                string favorite_color = 1;
                int32 favorite_number = 2;
                string name = 3;
                oneof pii_oneof {
                    int32 oneof_int32 = 4;
                    string oneof_string = 5;
                }
            }";
            var schema = new RegisteredSchema("topic-value", 1, 1, schemaStr, SchemaType.Protobuf, null);
            schema.RuleSet = new RuleSet(new List<Rule>(),
                new List<Rule>
                {
                    new Rule("testCEL", RuleKind.Transform, RuleMode.Write, "CEL_FIELD", null, null,
                        "typeName == 'STRING' ; value + '-suffix'", null, null, false)
                }
            );
            store[schemaStr] = 1;
            subjectStore["topic-value"] = new List<RegisteredSchema> { schema };
            var config = new ProtobufSerializerConfig
            {
                AutoRegisterSchemas = false,
                UseLatestVersion = true
            };
            var serializer = new ProtobufSerializer<Person>(schemaRegistryClient, config);
            var deserializer = new ProtobufDeserializer<Person>(schemaRegistryClient, null);

            var user = new Person
            {
                FavoriteColor = "blue",
                FavoriteNumber = 100,
                Name = "awesome",
                OneofString = "oneof"
            };

            Headers headers = new Headers();
            var bytes = await serializer.SerializeAsync(user, new SerializationContext(MessageComponentType.Value, testTopic, headers));
            var result = await deserializer.DeserializeAsync(bytes, false, new SerializationContext(MessageComponentType.Value, testTopic, headers));

            Assert.Equal("awesome-suffix", result.Name);
            Assert.Equal("blue-suffix", result.FavoriteColor);
            Assert.Equal(user.FavoriteNumber, result.FavoriteNumber);
            Assert.Equal("oneof-suffix", result.OneofString);
        }

        [Fact]
        public async Task CELFieldCondition()
        {
            string schemaStr = @"syntax = ""proto3"";
            import ""confluent/meta.proto"";

            package example;

            message Person {
                string favorite_color = 1;
                int32 favorite_number = 2;
                string name = 3;
                oneof pii_oneof {
                    int32 oneof_int32 = 4;
                    string oneof_string = 5;
                }
            }";
            var schema = new RegisteredSchema("topic-value", 1, 1, schemaStr, SchemaType.Protobuf, null);
            schema.RuleSet = new RuleSet(new List<Rule>(),
                new List<Rule>
                {
                    new Rule("testCEL", RuleKind.Condition, RuleMode.Write, "CEL_FIELD", null, null,
                        "name == 'name' ; value == 'awesome'", null, null, false)
                }
            );
            store[schemaStr] = 1;
            subjectStore["topic-value"] = new List<RegisteredSchema> { schema };
            var config = new ProtobufSerializerConfig
            {
                AutoRegisterSchemas = false,
                UseLatestVersion = true
            };
            var serializer = new ProtobufSerializer<Person>(schemaRegistryClient, config);
            var deserializer = new ProtobufDeserializer<Person>(schemaRegistryClient, null);

            var user = new Person
            {
                FavoriteColor = "blue",
                FavoriteNumber = 100,
                Name = "awesome",
                OneofString = "oneof"
            };

            Headers headers = new Headers();
            var bytes = await serializer.SerializeAsync(user, new SerializationContext(MessageComponentType.Value, testTopic, headers));
            var result = await deserializer.DeserializeAsync(bytes, false, new SerializationContext(MessageComponentType.Value, testTopic, headers));

            Assert.Equal("awesome", result.Name);
            Assert.Equal(user.FavoriteColor, result.FavoriteColor);
            Assert.Equal(user.FavoriteNumber, result.FavoriteNumber);
        }

        [Fact]
        public async Task CELFieldConditionFail()
        {
            string schemaStr = @"syntax = ""proto3"";
            import ""confluent/meta.proto"";

            package example;

            message Person {
                string favorite_color = 1;
                int32 favorite_number = 2;
                string name = 3;
                oneof pii_oneof {
                    int32 oneof_int32 = 4;
                    string oneof_string = 5;
                }
            }";
            var schema = new RegisteredSchema("topic-value", 1, 1, schemaStr, SchemaType.Protobuf, null);
            schema.RuleSet = new RuleSet(new List<Rule>(),
                new List<Rule>
                {
                    new Rule("testCEL", RuleKind.Condition, RuleMode.Write, "CEL_FIELD", null, null,
                        "name == 'name' ; value != 'awesome'", null, null, false)
                }
            );
            store[schemaStr] = 1;
            subjectStore["topic-value"] = new List<RegisteredSchema> { schema };
            var config = new ProtobufSerializerConfig
            {
                AutoRegisterSchemas = false,
                UseLatestVersion = true
            };
            var serializer = new ProtobufSerializer<Person>(schemaRegistryClient, config);

            var user = new Person
            {
                FavoriteColor = "blue",
                FavoriteNumber = 100,
                Name = "awesome",
                OneofString = "oneof"
            };

            Headers headers = new Headers();
            await Assert.ThrowsAnyAsync<Exception>(() => serializer.SerializeAsync(user, new SerializationContext(MessageComponentType.Value, testTopic, headers)));
        }

        [Fact]
        public async Task FieldEncryption()
        {
            string schemaStr = @"syntax = ""proto3"";
            import ""confluent/meta.proto"";

            package example;

            message PersonWithPic {
                string favorite_color = 1;
                int32 favorite_number = 2;
                string name = 3 [(.confluent.field_meta) = { tags: ""PII"" }];
                bytes picture = 4 [(.confluent.field_meta) = { tags: ""PII"" }];
            }";

            var schema = new RegisteredSchema("topic-value", 1, 1, schemaStr, SchemaType.Protobuf, null);
            schema.Metadata = new Metadata(new Dictionary<string, ISet<string>>
                {
                    ["example.PersonWithPic.name"] = new HashSet<string> { "PII" },
                    ["example.PersonWithPic.picture"] = new HashSet<string> { "PII" }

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
            var config = new ProtobufSerializerConfig
            {
                AutoRegisterSchemas = false,
                UseLatestVersion = true
            };
            config.Set("rules.secret", "mysecret");
            RuleRegistry ruleRegistry = new RuleRegistry();
            IRuleExecutor ruleExecutor = new FieldEncryptionExecutor(dekRegistryClient, clock);
            ruleRegistry.RegisterExecutor(ruleExecutor);
            var serializer = new ProtobufSerializer<PersonWithPic>(schemaRegistryClient, config, ruleRegistry);
            var deserializer = new ProtobufDeserializer<PersonWithPic>(schemaRegistryClient, null, ruleRegistry);


            var pic = new byte[] { 1, 2, 3 };
            var user = new PersonWithPic
            {
                FavoriteColor = "blue",
                FavoriteNumber = 100,
                Name = "awesome",
                Picture = ByteString.CopyFrom(pic)
            };

            Headers headers = new Headers();
            var bytes = await serializer.SerializeAsync(user, new SerializationContext(MessageComponentType.Value, testTopic, headers));
            var result = await deserializer.DeserializeAsync(bytes, false, new SerializationContext(MessageComponentType.Value, testTopic, headers));

            // The user name has been modified
            Assert.Equal("awesome", result.Name);
            Assert.Equal(user.FavoriteColor, result.FavoriteColor);
            Assert.Equal(user.FavoriteNumber, result.FavoriteNumber);
            Assert.True(pic.SequenceEqual(result.Picture));
        }

        [Fact]
        public async Task FieldEncryptionVariant()
        {
            string schemaStr = @"syntax = ""proto3"";
            import ""confluent/meta.proto"";
            import ""confluent/type/variant.proto"";

            package parity;

            message ParityPlain {
                .confluent.type.Variant data = 3 [(.confluent.field_meta) = { tags: ""PII"" }];
                string plain = 4;
            }";

            var schema = new RegisteredSchema("topic-value", 1, 1, schemaStr, SchemaType.Protobuf, null);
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
            var config = new ProtobufSerializerConfig
            {
                AutoRegisterSchemas = false,
                UseLatestVersion = true
            };
            config.Set("rules.secret", "mysecret");
            RuleRegistry ruleRegistry = new RuleRegistry();
            IRuleExecutor ruleExecutor = new FieldEncryptionExecutor(dekRegistryClient, clock);
            ruleRegistry.RegisterExecutor(ruleExecutor);
            var serializer = new ProtobufSerializer<ParityPlain>(schemaRegistryClient, config, ruleRegistry);
            var deserializer = new ProtobufDeserializer<ParityPlain>(schemaRegistryClient, null, ruleRegistry);

            var variant = SrVariant.ParseJson("{\"ssn\":\"123-45-6789\"}");
            var message = new ParityPlain
            {
                Data = new PbVariant
                {
                    Metadata = ByteString.CopyFrom(variant.MetadataBytes),
                    Value = ByteString.CopyFrom(variant.StandaloneValueBytes)
                },
                Plain = "hi"
            };

            Headers headers = new Headers();
            var bytes = await serializer.SerializeAsync(message, new SerializationContext(MessageComponentType.Value, testTopic, headers));

            // Both of the variant's byte fields go out encrypted.
            var raw = ParityPlain.Parser.ParseFrom(new SchemaId(SchemaType.Protobuf).FromBytes(bytes).ToArray());
            Assert.Equal("hi", raw.Plain);
            Assert.NotEqual(message.Data.Metadata, raw.Data.Metadata);
            Assert.NotEqual(message.Data.Value, raw.Data.Value);

            var result = await deserializer.DeserializeAsync(bytes, false, new SerializationContext(MessageComponentType.Value, testTopic, headers));
            Assert.Equal(message, result);
        }

        private const string VariantContainersImports = @"syntax = ""proto3"";
            import ""confluent/meta.proto"";
            import ""confluent/type/variant.proto"";

            package variantcontainers;
            ";

        private static PbVariant NewPbVariant(string json)
        {
            var variant = SrVariant.ParseJson(json);
            return new PbVariant
            {
                Metadata = ByteString.CopyFrom(variant.MetadataBytes),
                Value = ByteString.CopyFrom(variant.StandaloneValueBytes)
            };
        }

        /// <summary>
        ///     Writes the message with a PII ENCRYPT rule, returning the bytes written and the
        ///     message read back.
        /// </summary>
        private async Task<(byte[], T)> SerializeWithVariantEncryption<T>(string schemaStr, T message,
            bool tagged = true)
            where T : class, IMessage<T>, new()
        {
            var schema = new RegisteredSchema("topic-value", 1, 1, schemaStr, SchemaType.Protobuf, null);
            schema.RuleSet = new RuleSet(new List<Rule>(),
                new List<Rule>
                {
                    // Untagged, the rule applies to every field.
                    new Rule("encryptPII", RuleKind.Transform, RuleMode.WriteRead, "ENCRYPT",
                        tagged ? new HashSet<string> { "PII" } : null, new Dictionary<string, string>
                    {
                        ["encrypt.kek.name"] = "kek1",
                        ["encrypt.kms.type"] = "local-kms",
                        ["encrypt.kms.key.id"] = "mykey"
                    })
                }
            );
            store[schemaStr] = 1;
            subjectStore["topic-value"] = new List<RegisteredSchema> { schema };
            var config = new ProtobufSerializerConfig
            {
                AutoRegisterSchemas = false,
                UseLatestVersion = true
            };
            config.Set("rules.secret", "mysecret");
            RuleRegistry ruleRegistry = new RuleRegistry();
            ruleRegistry.RegisterExecutor(new FieldEncryptionExecutor(dekRegistryClient, clock));
            var serializer = new ProtobufSerializer<T>(schemaRegistryClient, config, ruleRegistry);
            var deserializer = new ProtobufDeserializer<T>(schemaRegistryClient, null, ruleRegistry);

            Headers headers = new Headers();
            var bytes = await serializer.SerializeAsync(message, new SerializationContext(MessageComponentType.Value, testTopic, headers));
            var result = await deserializer.DeserializeAsync(bytes, false, new SerializationContext(MessageComponentType.Value, testTopic, headers));
            return (bytes, result);
        }

        [Fact]
        public async Task FieldEncryptionRepeatedVariant()
        {
            string schemaStr = VariantContainersImports + @"
            message VariantList {
                repeated .confluent.type.Variant items = 1 [(.confluent.field_meta) = { tags: ""PII"" }];
            }";
            var message = new VariantList();
            message.Items.Add(NewPbVariant("{\"ssn\":\"123-45-6789\"}"));
            message.Items.Add(NewPbVariant("\"secret\""));

            var (bytes, result) = await SerializeWithVariantEncryption(schemaStr, message);

            // Every element's metadata and value go out encrypted.
            var raw = VariantList.Parser.ParseFrom(new SchemaId(SchemaType.Protobuf).FromBytes(bytes).ToArray());
            Assert.Equal(2, raw.Items.Count);
            for (int i = 0; i < raw.Items.Count; i++)
            {
                Assert.NotEqual(message.Items[i].Metadata, raw.Items[i].Metadata);
                Assert.NotEqual(message.Items[i].Value, raw.Items[i].Value);
            }
            Assert.Equal(message, result);
        }

        [Fact]
        public async Task FieldEncryptionMapOfVariant()
        {
            string schemaStr = VariantContainersImports + @"
            message VariantMap {
                map<string, .confluent.type.Variant> by_key = 1 [(.confluent.field_meta) = { tags: ""PII"" }];
            }";
            var message = new VariantMap();
            message.ByKey["a"] = NewPbVariant("{\"ssn\":\"123-45-6789\"}");
            message.ByKey["b"] = NewPbVariant("\"secret\"");

            var (bytes, result) = await SerializeWithVariantEncryption(schemaStr, message);

            // Every value's metadata and value go out encrypted.
            var raw = VariantMap.Parser.ParseFrom(new SchemaId(SchemaType.Protobuf).FromBytes(bytes).ToArray());
            Assert.Equal(2, raw.ByKey.Count);
            foreach (var entry in message.ByKey)
            {
                Assert.NotEqual(entry.Value.Metadata, raw.ByKey[entry.Key].Metadata);
                Assert.NotEqual(entry.Value.Value, raw.ByKey[entry.Key].Value);
            }
            Assert.Equal(message, result);
        }

        private const string ParityPlainSchema = @"syntax = ""proto3"";
            import ""confluent/meta.proto"";
            import ""confluent/type/variant.proto"";

            package parity;

            message ParityPlain {
                .confluent.type.Variant data = 3;
                string plain = 4;
            }";

        [Fact]
        public async Task FieldEncryptionUntaggedVariant()
        {
            var message = new ParityPlain { Data = NewPbVariant("{\"ssn\":\"123-45-6789\"}"), Plain = "hi" };
            var (bytes, result) = await SerializeWithVariantEncryption(ParityPlainSchema, message, tagged: false);

            // The string is encrypted too; the variant's metadata and value each are
            var raw = ParityPlain.Parser.ParseFrom(new SchemaId(SchemaType.Protobuf).FromBytes(bytes).ToArray());
            Assert.NotEqual("hi", raw.Plain);
            Assert.NotEqual(message.Data.Metadata, raw.Data.Metadata);
            Assert.NotEqual(message.Data.Value, raw.Data.Value);
            Assert.Equal(message, result);
        }

        [Fact]
        public async Task FieldEncryptionUntaggedRepeatedVariant()
        {
            string schemaStr = VariantContainersImports + @"
            message VariantList {
                repeated .confluent.type.Variant items = 1;
            }";
            var message = new VariantList();
            message.Items.Add(NewPbVariant("{\"ssn\":\"123-45-6789\"}"));
            message.Items.Add(NewPbVariant("\"secret\""));

            var (bytes, result) = await SerializeWithVariantEncryption(schemaStr, message, tagged: false);

            var raw = VariantList.Parser.ParseFrom(new SchemaId(SchemaType.Protobuf).FromBytes(bytes).ToArray());
            Assert.Equal(2, raw.Items.Count);
            for (int i = 0; i < raw.Items.Count; i++)
            {
                Assert.NotEqual(message.Items[i].Metadata, raw.Items[i].Metadata);
                Assert.NotEqual(message.Items[i].Value, raw.Items[i].Value);
            }
            Assert.Equal(message, result);
        }

        [Fact]
        public async Task FieldEncryptionUntaggedMapOfVariant()
        {
            string schemaStr = VariantContainersImports + @"
            message VariantMap {
                map<string, .confluent.type.Variant> by_key = 1;
            }";
            var message = new VariantMap();
            message.ByKey["a"] = NewPbVariant("{\"ssn\":\"123-45-6789\"}");
            message.ByKey["b"] = NewPbVariant("\"secret\"");

            var (bytes, result) = await SerializeWithVariantEncryption(schemaStr, message, tagged: false);

            var raw = VariantMap.Parser.ParseFrom(new SchemaId(SchemaType.Protobuf).FromBytes(bytes).ToArray());
            Assert.Equal(2, raw.ByKey.Count);
            foreach (var entry in message.ByKey)
            {
                Assert.NotEqual(entry.Value.Metadata, raw.ByKey[entry.Key].Metadata);
                Assert.NotEqual(entry.Value.Value, raw.ByKey[entry.Key].Value);
            }
            Assert.Equal(message, result);
        }

        [Fact]
        public async Task CELFieldTransformUntaggedVariant()
        {
            // CEL_FIELD hands the variant back as is, so the walk reaches its inner bytes
            string schemaStr = VariantContainersImports + @"
            message VariantOnly {
                .confluent.type.Variant data = 1;
            }";
            var schema = new RegisteredSchema("topic-value", 1, 1, schemaStr, SchemaType.Protobuf, null);
            schema.RuleSet = new RuleSet(new List<Rule>(),
                new List<Rule>
                {
                    new Rule("testCEL", RuleKind.Transform, RuleMode.Write, "CEL_FIELD", null, null,
                        "typeName == 'BYTES' && name == 'value' ? b'\\x0c\\x05' : value", null, null, false)
                }
            );
            store[schemaStr] = 1;
            subjectStore["topic-value"] = new List<RegisteredSchema> { schema };
            var config = new ProtobufSerializerConfig
            {
                AutoRegisterSchemas = false,
                UseLatestVersion = true
            };
            var serializer = new ProtobufSerializer<VariantOnly>(schemaRegistryClient, config);
            var deserializer = new ProtobufDeserializer<VariantOnly>(schemaRegistryClient, null);

            var message = new VariantOnly { Data = NewPbVariant("{\"ssn\":\"123-45-6789\"}") };
            var bytes = await serializer.SerializeAsync(message, new SerializationContext(MessageComponentType.Value, testTopic));
            var result = await deserializer.DeserializeAsync(bytes, false, new SerializationContext(MessageComponentType.Value, testTopic));

            Assert.Equal(message.Data.Metadata, result.Data.Metadata);
            Assert.Equal(ByteString.CopyFrom(0x0c, 0x05), result.Data.Value);
        }

        [Fact]
        public async Task PayloadEncryption()
        {
            string schemaStr = @"syntax = ""proto3"";
            import ""confluent/meta.proto"";

            package example;

            message PersonWithPic {
                string favorite_color = 1;
                int32 favorite_number = 2;
                string name = 3 [(.confluent.field_meta) = { tags: ""PII"" }];
                bytes picture = 4 [(.confluent.field_meta) = { tags: ""PII"" }];
            }";

            var schema = new RegisteredSchema("topic-value", 1, 1, schemaStr, SchemaType.Protobuf, null);
            schema.Metadata = new Metadata(new Dictionary<string, ISet<string>>
                {
                    ["example.PersonWithPic.name"] = new HashSet<string> { "PII" },
                    ["example.PersonWithPic.picture"] = new HashSet<string> { "PII" }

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
            var config = new ProtobufSerializerConfig
            {
                AutoRegisterSchemas = false,
                UseLatestVersion = true
            };
            config.Set("rules.secret", "mysecret");
            RuleRegistry ruleRegistry = new RuleRegistry();
            IRuleExecutor ruleExecutor = new EncryptionExecutor(dekRegistryClient, clock);
            ruleRegistry.RegisterExecutor(ruleExecutor);
            var serializer = new ProtobufSerializer<PersonWithPic>(schemaRegistryClient, config, ruleRegistry);
            var deserializer = new ProtobufDeserializer<PersonWithPic>(schemaRegistryClient, null, ruleRegistry);


            var pic = new byte[] { 1, 2, 3 };
            var user = new PersonWithPic
            {
                FavoriteColor = "blue",
                FavoriteNumber = 100,
                Name = "awesome",
                Picture = ByteString.CopyFrom(pic)
            };

            Headers headers = new Headers();
            var bytes = await serializer.SerializeAsync(user, new SerializationContext(MessageComponentType.Value, testTopic, headers));
            var result = await deserializer.DeserializeAsync(bytes, false, new SerializationContext(MessageComponentType.Value, testTopic, headers));

            // The user name has been modified
            Assert.Equal("awesome", result.Name);
            Assert.Equal(user.FavoriteColor, result.FavoriteColor);
            Assert.Equal(user.FavoriteNumber, result.FavoriteNumber);
            Assert.True(pic.SequenceEqual(result.Picture));
        }

        [Fact]
        public async Task ProtobufSerializerEncodesMessageIndexes()
        {
            var protoSerializer = new ProtobufSerializer<NestedOuter.Types.NestedMid2.Types.NestedLower>(schemaRegistryClient);

            var value = new NestedOuter.Types.NestedMid2.Types.NestedLower();
            value.Field2 = "field_2_value";

            var bytes = await protoSerializer.SerializeAsync(value, new SerializationContext(MessageComponentType.Value, testTopic));

            var schemaId = new SchemaId(SchemaType.Protobuf);
            schemaId.FromBytes(bytes);

            Assert.Equal(new[] {2, 1, 0}, schemaId.MessageIndexes);
        }

        [Fact]
        public void ProtobufDeserializerWithoutSchemaRegistry()
        {
            new ProtobufDeserializer<Person>();
            Assert.True(true); // if constructor does not throw exception we're ok
        }

        [Fact]
        public async Task AssociatedNameStrategy()
        {
            // Setup association for the topic
            var associatedSubject = "my-associated-proto-subject-value";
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

            var serializerConfig = new ProtobufSerializerConfig
            {
                AutoRegisterSchemas = true,
                SubjectNameStrategy = SubjectNameStrategy.Associated
            };
            var serializer = new ProtobufSerializer<Person>(schemaRegistryClient, serializerConfig);
            var deserializerConfig = new ProtobufDeserializerConfig
            {
                SubjectNameStrategy = SubjectNameStrategy.Associated
            };
            var deserializer = new ProtobufDeserializer<Person>(schemaRegistryClient, deserializerConfig);

            var person = new Person
            {
                FavoriteColor = "blue",
                FavoriteNumber = 100,
                Name = "awesome",
                OneofString = "oneof"
            };

            var bytes = await serializer.SerializeAsync(person, new SerializationContext(MessageComponentType.Value, testTopic));
            var result = await deserializer.DeserializeAsync(bytes, false, new SerializationContext(MessageComponentType.Value, testTopic));

            Assert.Equal(person.Name, result.Name);
            Assert.Equal(person.FavoriteColor, result.FavoriteColor);
            Assert.Equal(person.FavoriteNumber, result.FavoriteNumber);
        }

        [Fact]
        public async Task AssociatedNameStrategyWithFallback()
        {
            // No association is set up, so it should fall back to TopicNameStrategy
            var serializerConfig = new ProtobufSerializerConfig
            {
                AutoRegisterSchemas = true,
                SubjectNameStrategy = SubjectNameStrategy.Associated
            };
            var serializer = new ProtobufSerializer<Person>(schemaRegistryClient, serializerConfig);
            var deserializerConfig = new ProtobufDeserializerConfig
            {
                SubjectNameStrategy = SubjectNameStrategy.Associated
            };
            var deserializer = new ProtobufDeserializer<Person>(schemaRegistryClient, deserializerConfig);

            var person = new Person
            {
                FavoriteColor = "green",
                FavoriteNumber = 42,
                Name = "fallback",
                OneofString = "oneof"
            };

            var bytes = await serializer.SerializeAsync(person, new SerializationContext(MessageComponentType.Value, testTopic));
            var result = await deserializer.DeserializeAsync(bytes, false, new SerializationContext(MessageComponentType.Value, testTopic));

            Assert.Equal(person.Name, result.Name);
            Assert.Equal(person.FavoriteColor, result.FavoriteColor);
            Assert.Equal(person.FavoriteNumber, result.FavoriteNumber);
        }

        [Fact]
        public async Task AssociatedNameStrategyWithKafkaClusterId()
        {
            // Setup association for the topic with a specific kafka cluster ID as namespace
            var kafkaClusterId = "lkc-12345";
            var associatedSubject = "cluster-specific-proto-subject-value";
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

            var serializerConfig = new ProtobufSerializerConfig
            {
                AutoRegisterSchemas = true,
                SubjectNameStrategy = SubjectNameStrategy.Associated
            };
            serializerConfig.Set(Confluent.SchemaRegistry.AssociatedNameStrategy.KafkaClusterIdConfig, kafkaClusterId);
            var serializer = new ProtobufSerializer<Person>(schemaRegistryClient, serializerConfig);

            var deserializerConfig = new ProtobufDeserializerConfig
            {
                SubjectNameStrategy = SubjectNameStrategy.Associated
            };
            deserializerConfig.Set(Confluent.SchemaRegistry.AssociatedNameStrategy.KafkaClusterIdConfig, kafkaClusterId);
            var deserializer = new ProtobufDeserializer<Person>(schemaRegistryClient, deserializerConfig);

            var person = new Person
            {
                FavoriteColor = "purple",
                FavoriteNumber = 777,
                Name = "cluster-user",
                OneofString = "oneof"
            };

            var bytes = await serializer.SerializeAsync(person, new SerializationContext(MessageComponentType.Value, testTopic));
            var result = await deserializer.DeserializeAsync(bytes, false, new SerializationContext(MessageComponentType.Value, testTopic));

            Assert.Equal(person.Name, result.Name);
            Assert.Equal(person.FavoriteColor, result.FavoriteColor);
            Assert.Equal(person.FavoriteNumber, result.FavoriteNumber);
        }

        [Fact]
        public async Task MultiTopicReuseEncodesCorrectSchemaIdPerSubject()
        {
            var mockClient = new Moq.Mock<ISchemaRegistryClient>();
            mockClient.Setup(x => x.RegisterSchemaWithResponseAsync("topic-a-value", Moq.It.IsAny<Schema>(), Moq.It.IsAny<bool>()))
                .Returns((string s, Schema sc, bool _) => Task.FromResult(new RegisteredSchema(s, 1, 301, sc.SchemaString, sc.SchemaType, sc.References)));
            mockClient.Setup(x => x.RegisterSchemaWithResponseAsync("topic-b-value", Moq.It.IsAny<Schema>(), Moq.It.IsAny<bool>()))
                .Returns((string s, Schema sc, bool _) => Task.FromResult(new RegisteredSchema(s, 1, 402, sc.SchemaString, sc.SchemaType, sc.References)));

            var serializer = new ProtobufSerializer<Person>(mockClient.Object, new ProtobufSerializerConfig { SubjectNameStrategy = SubjectNameStrategy.Topic });
            var person = new Person { Name = "alice", FavoriteColor = "blue", FavoriteNumber = 1, OneofString = "x" };

            var bytesA1 = await serializer.SerializeAsync(person, new SerializationContext(MessageComponentType.Value, "topic-a"));
            var bytesB1 = await serializer.SerializeAsync(person, new SerializationContext(MessageComponentType.Value, "topic-b"));
            var bytesA2 = await serializer.SerializeAsync(person, new SerializationContext(MessageComponentType.Value, "topic-a"));

            Assert.Equal(301, System.Net.IPAddress.NetworkToHostOrder(BitConverter.ToInt32(bytesA1, 1)));
            Assert.Equal(402, System.Net.IPAddress.NetworkToHostOrder(BitConverter.ToInt32(bytesB1, 1)));
            Assert.Equal(301, System.Net.IPAddress.NetworkToHostOrder(BitConverter.ToInt32(bytesA2, 1)));
        }

        [Fact]
        public async Task SerializeDoesNotScheduleContinuations()
        {
            var serializer = CreateSerializerWithEncodingRules(new RuleRegistry());
            var context = new SerializationContext(MessageComponentType.Value, testTopic, new Headers());
            var person = new Person { Name = "awesome" };
            // The first call parses and caches the schema.
            var expected = await serializer.SerializeAsync(person, context);
            var scheduler = new QueueCountingTaskScheduler();

            var bytes = await Task.Factory.StartNew(
                () =>
                {
                    var task = serializer.SerializeAsync(person, context);
                    // Also catches work queued to any other scheduler.
                    Assert.True(task.IsCompleted);
                    return task;
                },
                CancellationToken.None, TaskCreationOptions.None, scheduler).Unwrap();

            Assert.Equal(expected, bytes);
            // Only the task started above.
            Assert.Equal(1, scheduler.QueuedCount);
        }

        [Fact]
        public async Task PayloadEncryptionFail()
        {
            var ruleRegistry = new RuleRegistry();
            ruleRegistry.RegisterExecutor(new EncryptionExecutor(dekRegistryClient, clock));
            // No encrypt.kek.name, so the rule fails.
            var serializer = CreateSerializerWithEncodingRules(ruleRegistry,
                new Rule("encryptPII", RuleKind.Transform, RuleMode.WriteRead, "ENCRYPT_PAYLOAD", null,
                    new Dictionary<string, string>()));
            var context = new SerializationContext(MessageComponentType.Value, testTopic, new Headers());

            var failure = await Assert.ThrowsAsync<System.Runtime.Serialization.SerializationException>(
                () => serializer.SerializeAsync(new Person { Name = "awesome" }, context));
            Assert.IsType<RuleException>(failure.InnerException);
        }

        private ProtobufSerializer<Person> CreateSerializerWithEncodingRules(RuleRegistry ruleRegistry, params Rule[] rules)
        {
            string schemaStr = @"syntax = ""proto3"";
            package example;

            message Person {
                string favorite_color = 1;
                int32 favorite_number = 2;
                string name = 3;
                oneof pii_oneof {
                    int32 oneof_int32 = 4;
                    string oneof_string = 5;
                }
            }";
            var schema = new RegisteredSchema("topic-value", 1, 1, schemaStr, SchemaType.Protobuf, null);
            schema.RuleSet = new RuleSet(new List<Rule>(), new List<Rule>(), rules.ToList());
            store[schemaStr] = 1;
            subjectStore["topic-value"] = new List<RegisteredSchema> { schema };
            var config = new ProtobufSerializerConfig
            {
                AutoRegisterSchemas = false,
                UseLatestVersion = true
            };
            return new ProtobufSerializer<Person>(schemaRegistryClient, config, ruleRegistry);
        }

        private sealed class QueueCountingTaskScheduler : TaskScheduler
        {
            private int queuedCount;

            public int QueuedCount => Volatile.Read(ref queuedCount);

            protected override void QueueTask(Task task)
            {
                Interlocked.Increment(ref queuedCount);
                ThreadPool.QueueUserWorkItem(_ => TryExecuteTask(task));
            }

            protected override bool TryExecuteTaskInline(Task task, bool taskWasPreviouslyQueued) => false;

            protected override IEnumerable<Task> GetScheduledTasks() => Array.Empty<Task>();
        }
    }
}
