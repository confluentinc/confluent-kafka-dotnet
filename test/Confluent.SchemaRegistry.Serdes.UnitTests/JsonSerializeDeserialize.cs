// Copyright 2020-2023 Confluent Inc.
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

using Confluent.Kafka;
using Confluent.SchemaRegistry.Encryption;
using Newtonsoft.Json;
using Newtonsoft.Json.Linq;
using Newtonsoft.Json.Serialization;
using System;
using System.Collections.Generic;
using System.IO;
using System.Text;
using System.Threading.Tasks;
using Xunit;
#if NET8_0_OR_GREATER
using Newtonsoft.Json.Converters;
using NewtonsoftJsonSchemaGeneratorSettings = NJsonSchema.NewtonsoftJson.Generation.NewtonsoftJsonSchemaGeneratorSettings;
#else
using NJsonSchema.Generation;
using NewtonsoftJsonSchemaGeneratorSettings = NJsonSchema.Generation.JsonSchemaGeneratorSettings;
#endif


namespace Confluent.SchemaRegistry.Serdes.UnitTests
{
    public class JsonSerializeDeserializeTests : BaseSerializeDeserializeTests
    {
        public string schema1 = @"
{
  ""$schema"": ""http://json-schema.org/draft-07/schema#"",
  ""title"": ""Schema1"",
  ""$id"": ""schema1.json"",
  ""type"": ""object"",
  ""properties"": {
    ""field1"": {
      ""type"": ""string""
    },
    ""field2"": {
      ""type"": ""integer""
    },
    ""field3"": {
      ""$ref"": ""schema2.json#/definitions/field""
    }
  }
}
";
        public string schema2 = @"
{
  ""$schema"": ""http://json-schema.org/draft-07/schema#"",
  ""$id"": ""schema2.json"",
  ""title"": ""Schema2"",
  ""type"": ""object"",
  ""definitions"": {
    ""field"": {
      ""type"": ""boolean""
    }
  }
}
";
        public string schema1NoId = @"
{
  ""$schema"": ""http://json-schema.org/draft-07/schema#"",
  ""title"": ""Schema1"",
  ""type"": ""object"",
  ""properties"": {
    ""field1"": {
      ""type"": ""string""
    },
    ""field2"": {
      ""type"": ""integer""
    },
    ""field3"": {
      ""$ref"": ""http://schema2.json#/definitions/field""
    }
  }
}
";
        public string schema2NoId = @"
{
  ""$schema"": ""http://json-schema.org/draft-07/schema#"",
  ""title"": ""Schema2"",
  ""type"": ""object"",
  ""definitions"": {
    ""field"": {
      ""type"": ""boolean""
    }
  }
}
";
        public class Schema1
        {
            public string Field1 { get; set; }
            
            public int Field2 { get; set; }
            
            public bool Field3 { get; set; }
        }

        public class UInt32Value
        {
            public int Value { get; set; }
        }

#nullable enable
        public class NonNullStringValue
        {
            public string Value { get; set; } = "";

            public NestedNonNullStringValue Nested { get; set; } = new();
        }

        public class NestedInArrayMessageType
        {
            public NestedRequiredValue[] ArrayOfNestedProperties { get; set; }
        }

        public class NestedRequiredValue
        {
            [Newtonsoft.Json.JsonProperty(Required = Required.Always, NullValueHandling = Newtonsoft.Json.NullValueHandling.Ignore)]
            public string Value { get; set; } = "";
        }
        public class NestedNonNullStringValue
        {
            public string Value { get; set; } = "";
        }
#nullable disable

        private class UInt32ValueMultiplyConverter : JsonConverter
        {
            public override void WriteJson(JsonWriter writer, object value, JsonSerializer serializer)
            {
                var newValue = ((UInt32Value)value).Value * 2;
                writer.WriteStartObject();
                writer.WritePropertyName("Value");
                writer.WriteValue(newValue);
                writer.WriteEndObject();
            }

            public override object ReadJson(JsonReader reader, Type objectType, object existingValue,
                JsonSerializer serializer)
            {
                if (reader.TokenType == JsonToken.StartObject)
                {
                    reader.Read();
                }

                var value = reader.ReadAsInt32() ?? 0;
                reader.Read();
                return new UInt32Value
                {
                    Value = value / 2
                };
            }

            public override bool CanConvert(Type objectType) => objectType == typeof(UInt32Value);
        }

        public enum EnumType
        {
            None,
            EnumValue = 1234,
            OtherValue = 5678
        }

        public class EnumObject
        {
            public EnumType Value { get; set; }
        }

        [Newtonsoft.Json.JsonConverter(typeof(Newtonsoft.Json.Converters.StringEnumConverter))]
        public enum OrderStatus
        {
            OPEN,
            CLOSED
        }

        public class Order
        {
            [JsonProperty("status")]
            public OrderStatus Status { get; set; }
        }

        private ISchemaRegistryClient schemaRegistryClientJsonRef;

        public JsonSerializeDeserializeTests() : base()
        {
        }

        [Fact]
        public async Task Null()
        {
            var jsonSerializer = new JsonSerializer<UInt32Value>(schemaRegistryClient);
            var jsonDeserializer = new JsonDeserializer<UInt32Value>(schemaRegistryClient);

            var bytes = await jsonSerializer
                .SerializeAsync(null, new SerializationContext(MessageComponentType.Value, testTopic));
            Assert.Null(bytes);
            Assert.Null(await jsonDeserializer
                .DeserializeAsync(bytes, true, new SerializationContext(MessageComponentType.Value, testTopic)));
        }


        [Fact]
        public async Task UInt32SerDe()
        {
            var jsonSerializer = new JsonSerializer<UInt32Value>(schemaRegistryClient);
            var jsonDeserializer = new JsonDeserializer<UInt32Value>();

            var v = new UInt32Value { Value = 1234 };
            var bytes = await jsonSerializer
                .SerializeAsync(v, new SerializationContext(MessageComponentType.Value, testTopic));
            Assert.Equal(v.Value,
                (await jsonDeserializer
                    .DeserializeAsync(bytes, false, new SerializationContext(MessageComponentType.Value, testTopic)))
                    .Value);
        }

        [Fact]
        public async Task WithJsonSerializerSettingsSerDe()
        {
            const int value = 1234;
            var expectedJson = $"{{\"Value\":{value * 2}}}";
            var jsonSchemaGeneratorSettings = new NewtonsoftJsonSchemaGeneratorSettings
            {
                SerializerSettings = new JsonSerializerSettings
                {
                    Converters = new List<JsonConverter>
                    {
                        new UInt32ValueMultiplyConverter()
                    },
                    ContractResolver = new DefaultContractResolver()
                }
            };

            var jsonSerializer = new JsonSerializer<UInt32Value>(schemaRegistryClient,
                jsonSchemaGeneratorSettings: jsonSchemaGeneratorSettings);
            var jsonDeserializer =
                new JsonDeserializer<UInt32Value>(jsonSchemaGeneratorSettings: jsonSchemaGeneratorSettings);

            var v = new UInt32Value { Value = value };
            var bytes = await jsonSerializer.SerializeAsync(v,
                new SerializationContext(MessageComponentType.Value, testTopic));
            Assert.NotNull(bytes);
            Assert.Equal(expectedJson, Encoding.UTF8.GetString(bytes.AsSpan().Slice(5)));

            var actual = await jsonDeserializer.DeserializeAsync(bytes, false,
                new SerializationContext(MessageComponentType.Value, testTopic));
            Assert.NotNull(actual);
            Assert.Equal(v.Value, actual.Value);
        }

        [Fact]
        public async Task WithJsonSchemaExternalReferencesAsync()
        {
            var subject1 = $"{testTopic}-Schema1";
            var subject2 = $"{testTopic}-Schema2";

            var registeredSchema2 = new RegisteredSchema(subject2, 1, 1, schema2, SchemaType.Json, null);
            store[schema2] = 1;
            subjectStore[subject2] = new List<RegisteredSchema> { registeredSchema2 };

            var refs = new List<SchemaReference> { new SchemaReference("schema2.json", subject2, 1) };
            var registeredSchema1 = new RegisteredSchema(subject1, 1, 2, schema1, SchemaType.Json, refs);
            store[schema1] = 2;
            subjectStore[subject1] = new List<RegisteredSchema> { registeredSchema1 }; 
            
            var jsonSerializerConfig = new JsonSerializerConfig
            {
                UseLatestVersion = true,
                AutoRegisterSchemas = false,
                SubjectNameStrategy = SubjectNameStrategy.TopicRecord
            };
            
            var jsonSchemaGeneratorSettings = new NewtonsoftJsonSchemaGeneratorSettings
            {
                SerializerSettings = new JsonSerializerSettings
                {
                    ContractResolver = new DefaultContractResolver
                    {
                        NamingStrategy = new CamelCaseNamingStrategy()
                    }
                }
            };
            
            var jsonSerializer = new JsonSerializer<Schema1>(schemaRegistryClient, registeredSchema1,
                jsonSerializerConfig, jsonSchemaGeneratorSettings);
            var jsonDeserializer = new JsonDeserializer<Schema1>(schemaRegistryClient, registeredSchema1);
            var v = new Schema1
            {
                Field1 = "Hello",
                Field2 = 123,
                Field3 = true
            };
            string expectedJson = "{\"field1\":\"Hello\",\"field2\":123,\"field3\":true}";
            var bytes = await jsonSerializer.SerializeAsync(v, new SerializationContext(MessageComponentType.Value, testTopic));
            Assert.NotNull(bytes);
            Assert.Equal(expectedJson, Encoding.UTF8.GetString(bytes.AsSpan().Slice(5)));

            var actual = await jsonDeserializer.DeserializeAsync(bytes, false, new SerializationContext(MessageComponentType.Value, testTopic));
            Assert.Equal(v.Field3, actual.Field3);
        }

        [Fact]
        public async Task WithJsonSchemaExternalReferencesNoIdAsync()
        {
            var subject1 = $"{testTopic}-Schema1";
            var subject2 = $"{testTopic}-Schema2";

            var registeredSchema2 = new RegisteredSchema(subject2, 1, 1, schema2NoId, SchemaType.Json, null);
            store[schema2NoId] = 1;
            subjectStore[subject2] = new List<RegisteredSchema> { registeredSchema2 };

            var refs = new List<SchemaReference> { new SchemaReference("http://schema2.json", subject2, 1) };
            var registeredSchema1 = new RegisteredSchema(subject1, 1, 2, schema1NoId, SchemaType.Json, refs);
            store[schema1NoId] = 2;
            subjectStore[subject1] = new List<RegisteredSchema> { registeredSchema1 };

            var jsonSerializerConfig = new JsonSerializerConfig
            {
                UseLatestVersion = true,
                AutoRegisterSchemas = false,
                SubjectNameStrategy = SubjectNameStrategy.TopicRecord
            };

            var jsonSchemaGeneratorSettings = new NewtonsoftJsonSchemaGeneratorSettings
            {
                SerializerSettings = new JsonSerializerSettings
                {
                    ContractResolver = new DefaultContractResolver
                    {
                        NamingStrategy = new CamelCaseNamingStrategy()
                    }
                }
            };

            var jsonSerializer = new JsonSerializer<Schema1>(schemaRegistryClient, registeredSchema1,
                jsonSerializerConfig, jsonSchemaGeneratorSettings);
            var jsonDeserializer = new JsonDeserializer<Schema1>(schemaRegistryClient, registeredSchema1);
            var v = new Schema1
            {
                Field1 = "Hello",
                Field2 = 123,
                Field3 = true
            };
            string expectedJson = "{\"field1\":\"Hello\",\"field2\":123,\"field3\":true}";
            var bytes = await jsonSerializer.SerializeAsync(v, new SerializationContext(MessageComponentType.Value, testTopic));
            Assert.NotNull(bytes);
            Assert.Equal(expectedJson, Encoding.UTF8.GetString(bytes.AsSpan().Slice(5)));

            var actual = await jsonDeserializer.DeserializeAsync(bytes, false, new SerializationContext(MessageComponentType.Value, testTopic));
            Assert.Equal(v.Field3, actual.Field3);
        }

#if NET8_0_OR_GREATER
        [Theory]
        [InlineData("CamelCaseString", EnumType.EnumValue, "{\"Value\":\"enumValue\"}")]
        [InlineData("String", EnumType.None, "{\"Value\":\"None\"}")]
        [InlineData("Integer", EnumType.OtherValue, "{\"Value\":5678}")]
        public async Task WithJsonSchemaGeneratorSettingsSerDe(string enumHandling, EnumType value,
            string expectedJson)
        {
            var serializerSettings = enumHandling switch
            {
                "CamelCaseString" => new JsonSerializerSettings { Converters = { new StringEnumConverter(new CamelCaseNamingStrategy()) } },
                "String" => new JsonSerializerSettings { Converters = { new StringEnumConverter() } },
                "Integer" => new JsonSerializerSettings(),
                _ => throw new ArgumentException("Invalid enumHandling value", nameof(enumHandling)),
            };
            
            var jsonSchemaGeneratorSettings = new NewtonsoftJsonSchemaGeneratorSettings
            {
                SerializerSettings = serializerSettings,
            };
            var jsonSerializer = new JsonSerializer<EnumObject>(schemaRegistryClient,
                jsonSchemaGeneratorSettings: jsonSchemaGeneratorSettings);
            var jsonDeserializer =
                new JsonDeserializer<EnumObject>(jsonSchemaGeneratorSettings: jsonSchemaGeneratorSettings);
            var v = new EnumObject { Value = value };
            var bytes = await jsonSerializer.SerializeAsync(v,
                new SerializationContext(MessageComponentType.Value, testTopic));
            Assert.NotNull(bytes);
            Assert.Equal(expectedJson, Encoding.UTF8.GetString(bytes.AsSpan().Slice(5)));
            var actual = await jsonDeserializer.DeserializeAsync(bytes, false,
                new SerializationContext(MessageComponentType.Value, testTopic));
            Assert.NotNull(actual);
            Assert.Equal(actual.Value, value);
        }
#else
        [Theory]
        [InlineData(EnumHandling.CamelCaseString, EnumType.EnumValue, "{\"Value\":\"enumValue\"}")]
        [InlineData(EnumHandling.String, EnumType.None, "{\"Value\":\"None\"}")]
        [InlineData(EnumHandling.Integer, EnumType.OtherValue, "{\"Value\":5678}")]
        public async Task WithJsonSchemaGeneratorSettingsSerDe(EnumHandling enumHandling, EnumType value,
            string expectedJson)
        {
            var jsonSchemaGeneratorSettings = new NewtonsoftJsonSchemaGeneratorSettings
            {
                DefaultEnumHandling = enumHandling
            };

            var jsonSerializer = new JsonSerializer<EnumObject>(schemaRegistryClient,
                jsonSchemaGeneratorSettings: jsonSchemaGeneratorSettings);
            var jsonDeserializer =
                new JsonDeserializer<EnumObject>(jsonSchemaGeneratorSettings: jsonSchemaGeneratorSettings);

            var v = new EnumObject { Value = value };
            var bytes = await jsonSerializer.SerializeAsync(v,
                new SerializationContext(MessageComponentType.Value, testTopic));
            Assert.NotNull(bytes);
            Assert.Equal(expectedJson, Encoding.UTF8.GetString(bytes.AsSpan().Slice(5)));

            var actual = await jsonDeserializer.DeserializeAsync(bytes, false,
                new SerializationContext(MessageComponentType.Value, testTopic));
            Assert.NotNull(actual);
            Assert.Equal(actual.Value, value);
        }
#endif

        [Fact]
        public async Task ValidationFailureReturnsPath()
        {
            var jsonSerializer = new JsonSerializer<NonNullStringValue>(schemaRegistryClient);

            var v = new NonNullStringValue { Value = null };

            try
            {
                await jsonSerializer.SerializeAsync(v, new SerializationContext(MessageComponentType.Value, testTopic));
                Assert.Fail("Serialization did not throw an expected exception");
            }
            catch (InvalidDataException ex)
            {
                Assert.Equal("Schema validation failed for properties: [#/Value]", ex.Message);
            }
            catch (Exception ex)
            {
                Assert.Fail(
                    $"Serialization threw exception of type {ex.GetType().FullName} instead of the expected {typeof(InvalidDataException).FullName}");
            }
        }

        [Fact]
        public async Task NestedValidationFailureReturnsPath()
        {
            var jsonSerializer = new JsonSerializer<NonNullStringValue>(schemaRegistryClient);

            var v = new NonNullStringValue
            {
                Nested = new()
                {
                    Value = null
                }
            };

            try
            {
                await jsonSerializer.SerializeAsync(v, new SerializationContext(MessageComponentType.Value, testTopic));
                Assert.Fail("Serialization did not throw an expected exception");
            }
            catch (InvalidDataException ex)
            {
                Assert.Equal("Schema validation failed for properties: [#/Nested.Value]", ex.Message);
            }
            catch (Exception ex)
            {
                Assert.Fail(
                    $"Serialization threw exception of type {ex.GetType().FullName} instead of the expected {typeof(InvalidDataException).FullName}");
            }
        }
        
        [Fact]
        public async Task ChildValidationErrorsAreIncludedInErrorMessage()
        {
            var jsonSerializer = new JsonSerializer<NestedInArrayMessageType>(schemaRegistryClient);

            var v = new NestedInArrayMessageType
            {
                ArrayOfNestedProperties = new []
                {
                    new  NestedRequiredValue()
                    {
                        Value = null
                    }
                }
            };

            try
            {
                await jsonSerializer.SerializeAsync(v, new SerializationContext(MessageComponentType.Value, testTopic));
                Assert.Fail("Serialization did not throw an expected exception");
            }
            catch (InvalidDataException ex)
            {
                Assert.Equal("Schema validation failed for properties: [#/ArrayOfNestedProperties[0].Value]", ex.Message);
            }
            catch (Exception ex)
            {
                Assert.Fail(
                    $"Serialization threw exception of type {ex.GetType().FullName} instead of the expected {typeof(InvalidDataException).FullName}");
            }
        }

        [Fact]
        public async Task ValidationUseLatest()
        {
            var schemaStr = @"{
              ""type"": ""object"",
              ""properties"": {
                ""favorite_color"": {
                  ""type"": ""string""
                },
                ""favorite_number"": {
                  ""type"": ""string""
                },
                ""name"": {
                  ""type"": ""string""
                }
              }
            }";

            var schema = new RegisteredSchema("topic-value", 1, 1, schemaStr, SchemaType.Json, null);
            store[schemaStr] = 1;
            subjectStore["topic-value"] = new List<RegisteredSchema> { schema };
            var config = new JsonSerializerConfig
            {
                AutoRegisterSchemas = false,
                UseLatestVersion = true
            };
            RuleRegistry ruleRegistry = new RuleRegistry();
            var serializer = new JsonSerializer<Customer>(schemaRegistryClient, config, null,
                ruleRegistry);

            var user = new Customer
            {
                FavoriteColor = "blue",
                FavoriteNumber = 100,
                Name = "awesome"
            };

            try
            {
                await serializer.SerializeAsync(user, new SerializationContext(MessageComponentType.Value, testTopic));
                Assert.Fail("Serialization did not throw an expected exception");
            }
            catch (InvalidDataException ex)
            {
                Assert.Equal("Schema validation failed for properties: [#/favorite_number]", ex.Message);
            }
            catch (Exception ex)
            {
                Assert.Fail(
                    $"Serialization threw exception of type {ex.GetType().FullName} instead of the expected {typeof(InvalidDataException).FullName}");
            }
        }

        [Fact]
        public async Task WithGuidInHeader()
        {
            var schemaStr = @"{
              ""type"": ""object"",
              ""properties"": {
                ""favorite_color"": {
                  ""type"": ""string""
                },
                ""favorite_number"": {
                  ""type"": ""number""
                },
                ""name"": {
                  ""type"": ""string""
                }
              }
            }";
            var nullGuid = "00000000-0000-0000-0000-000000000000";
            var schema = new RegisteredSchema("topic-value", 1, 1, nullGuid, schemaStr, SchemaType.Json, null);
            store[schemaStr] = 1;
            subjectStore["topic-value"] = new List<RegisteredSchema> { schema };
            var config = new JsonSerializerConfig
            {
                AutoRegisterSchemas = false,
                UseLatestVersion = true,
                SchemaIdStrategy = SchemaIdSerializerStrategy.Header
            };
            var serializer = new JsonSerializer<Customer>(schemaRegistryClient, config);
            var deserializer = new JsonDeserializer<Customer>(schemaRegistryClient);

            var user = new Customer
            {
                FavoriteColor = "blue",
                FavoriteNumber = 100,
                Name = "awesome"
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
            var schemaStr = @"{
              ""type"": ""object"",
              ""properties"": {
                ""favorite_color"": {
                  ""type"": ""string""
                },
                ""favorite_number"": {
                  ""type"": ""number""
                },
                ""name"": {
                  ""type"": ""string""
                }
              }
            }";
            var schema = new RegisteredSchema("topic-value", 1, 1, schemaStr, SchemaType.Json, null);
            schema.RuleSet = new RuleSet(new List<Rule>(),
                new List<Rule>
                {
                    new Rule("testCEL", RuleKind.Condition, RuleMode.Write, "CEL", null, null, 
                        "message.name == 'awesome'", null, null, false)
                }
            );
            store[schemaStr] = 1;
            subjectStore["topic-value"] = new List<RegisteredSchema> { schema }; 
            var config = new JsonSerializerConfig
            {
                AutoRegisterSchemas = false,
                UseLatestVersion = true
            };
            var serializer = new JsonSerializer<Customer>(schemaRegistryClient, config);
            var deserializer = new JsonDeserializer<Customer>(schemaRegistryClient);

            var user = new Customer
            {
                FavoriteColor = "blue",
                FavoriteNumber = 100,
                Name = "awesome"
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
            var schemaStr = @"{
              ""type"": ""object"",
              ""properties"": {
                ""favorite_color"": {
                  ""type"": ""string""
                },
                ""favorite_number"": {
                  ""type"": ""number""
                },
                ""name"": {
                  ""type"": ""string""
                }
              }
            }";
            var schema = new RegisteredSchema("topic-value", 1, 1, schemaStr, SchemaType.Json, null);
            schema.RuleSet = new RuleSet(new List<Rule>(),
                new List<Rule>
                {
                    new Rule("testCEL", RuleKind.Condition, RuleMode.Write, "CEL", null, null, 
                        "message.name != 'awesome'", null, null, false)
                }
            );
            store[schemaStr] = 1;
            subjectStore["topic-value"] = new List<RegisteredSchema> { schema }; 
            var config = new JsonSerializerConfig
            {
                AutoRegisterSchemas = false,
                UseLatestVersion = true
            };
            var serializer = new JsonSerializer<Customer>(schemaRegistryClient, config);

            var user = new Customer
            {
                FavoriteColor = "blue",
                FavoriteNumber = 100,
                Name = "awesome"
            };

            Headers headers = new Headers();
            await Assert.ThrowsAnyAsync<Exception>(() => serializer.SerializeAsync(user, new SerializationContext(MessageComponentType.Value, testTopic, headers)));
        }

        [Fact]
        public async Task CELFieldTransform()
        {
            var schemaStr = @"{
              ""type"": ""object"",
              ""properties"": {
                ""favorite_color"": {
                  ""type"": ""string""
                },
                ""favorite_number"": {
                  ""type"": ""number""
                },
                ""name"": {
                  ""type"": ""string""
                }
              }
            }";
            var schema = new RegisteredSchema("topic-value", 1, 1, schemaStr, SchemaType.Json, null);
            schema.RuleSet = new RuleSet(new List<Rule>(),
                new List<Rule>
                {
                    new Rule("testCEL", RuleKind.Transform, RuleMode.Write, "CEL_FIELD", null, null,
                        "typeName == 'STRING' ; value + '-suffix'", null, null, false)
                }
            );
            store[schemaStr] = 1;
            subjectStore["topic-value"] = new List<RegisteredSchema> { schema };
            var config = new JsonSerializerConfig
            {
                AutoRegisterSchemas = false,
                UseLatestVersion = true
            };
            var serializer = new JsonSerializer<Customer>(schemaRegistryClient, config);
            var deserializer = new JsonDeserializer<Customer>(schemaRegistryClient);

            var user = new Customer
            {
                FavoriteColor = "blue",
                FavoriteNumber = 100,
                Name = "awesome"
            };

            Headers headers = new Headers();
            var bytes = await serializer.SerializeAsync(user, new SerializationContext(MessageComponentType.Value, testTopic, headers));
            var result = await deserializer.DeserializeAsync(bytes, false, new SerializationContext(MessageComponentType.Value, testTopic, headers));

            Assert.Equal("awesome-suffix", result.Name);
            Assert.Equal("blue-suffix", result.FavoriteColor);
            Assert.Equal(user.FavoriteNumber, result.FavoriteNumber);
        }

        [Fact]
        public async Task CELFieldTransformWithNullable()
        {
            var schemaStr = @"{
              ""type"": ""object"",
              ""properties"": {
                ""favorite_color"": {
                  ""type"": ""string""
                },
                ""favorite_number"": {
                  ""type"": ""number""
                },
                ""name"": {
                  ""type"": [""string"", ""null""]
                }
              }
            }";
            var schema = new RegisteredSchema("topic-value", 1, 1, schemaStr, SchemaType.Json, null);
            schema.RuleSet = new RuleSet(new List<Rule>(),
                new List<Rule>
                {
                    new Rule("testCEL", RuleKind.Transform, RuleMode.Write, "CEL_FIELD", null, null,
                        "typeName == 'STRING' ; value + '-suffix'", null, null, false)
                }
            );
            store[schemaStr] = 1;
            subjectStore["topic-value"] = new List<RegisteredSchema> { schema };
            var config = new JsonSerializerConfig
            {
                AutoRegisterSchemas = false,
                UseLatestVersion = true
            };
            var serializer = new JsonSerializer<Customer>(schemaRegistryClient, config);
            var deserializer = new JsonDeserializer<Customer>(schemaRegistryClient);

            var user = new Customer
            {
                FavoriteColor = "blue",
                FavoriteNumber = 100,
                Name = "awesome"
            };

            Headers headers = new Headers();
            var bytes = await serializer.SerializeAsync(user, new SerializationContext(MessageComponentType.Value, testTopic, headers));
            var result = await deserializer.DeserializeAsync(bytes, false, new SerializationContext(MessageComponentType.Value, testTopic, headers));

            Assert.Equal("awesome-suffix", result.Name);
            Assert.Equal("blue-suffix", result.FavoriteColor);
            Assert.Equal(user.FavoriteNumber, result.FavoriteNumber);
        }

        [Fact]
        public async Task CELFieldTransformEnum()
        {
            var schemaStr = @"{
              ""type"": ""object"",
              ""properties"": {
                ""status"": {
                  ""type"": ""string"",
                  ""enum"": [""OPEN"", ""CLOSED""]
                }
              }
            }";
            var schema = new RegisteredSchema("topic-value", 1, 1, schemaStr, SchemaType.Json, null);
            schema.RuleSet = new RuleSet(new List<Rule>(),
                new List<Rule>
                {
                    new Rule("testCEL", RuleKind.Transform, RuleMode.Write, "CEL_FIELD", null, null,
                        "name == 'status' && value == 'OPEN' ; 'CLOSED'", null, null, false)
                }
            );
            store[schemaStr] = 1;
            subjectStore["topic-value"] = new List<RegisteredSchema> { schema };
            var config = new JsonSerializerConfig
            {
                AutoRegisterSchemas = false,
                UseLatestVersion = true
            };
            var serializer = new JsonSerializer<JObject>(schemaRegistryClient, config);
            var deserializer = new JsonDeserializer<JObject>(schemaRegistryClient);

            var order = new Order
            {
                Status = OrderStatus.OPEN
            };
            var newtonsoftSerializer = Newtonsoft.Json.JsonSerializer.Create(
                new JsonSerializerSettings { Converters = { new Newtonsoft.Json.Converters.StringEnumConverter() } });
            var jObject = JObject.FromObject(order, newtonsoftSerializer);

            Headers headers = new Headers();
            var bytes = await serializer.SerializeAsync(jObject, new SerializationContext(MessageComponentType.Value, testTopic, headers));
            var result = await deserializer.DeserializeAsync(bytes, false, new SerializationContext(MessageComponentType.Value, testTopic, headers));

            var resultOrder = result.ToObject<Order>(newtonsoftSerializer);
            Assert.Equal(OrderStatus.CLOSED, resultOrder.Status);
        }

        [Fact]
        public async Task FieldEncryptionEnum()
        {
            var schemaStr = @"{
              ""type"": ""object"",
              ""properties"": {
                ""status"": {
                  ""type"": ""string"",
                  ""confluent:tags"": [ ""PII"" ]
                }
              }
            }";
            var schema = new RegisteredSchema("topic-value", 1, 1, schemaStr, SchemaType.Json, null);
            schema.Metadata = new Metadata(new Dictionary<string, ISet<string>>
                {
                    ["$.status"] = new HashSet<string> { "PII" }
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
            var config = new JsonSerializerConfig
            {
                AutoRegisterSchemas = false,
                UseLatestVersion = true
            };
            config.Set("rules.secret", "mysecret");
            RuleRegistry ruleRegistry = new RuleRegistry();
            IRuleExecutor ruleExecutor = new FieldEncryptionExecutor(dekRegistryClient, clock);
            ruleRegistry.RegisterExecutor(ruleExecutor);
            var serializer = new JsonSerializer<JObject>(schemaRegistryClient, config, null, ruleRegistry);
            var deserializer = new JsonDeserializer<JObject>(schemaRegistryClient, null, null, ruleRegistry);

            var order = new Order
            {
                Status = OrderStatus.OPEN
            };
            var newtonsoftSerializer = Newtonsoft.Json.JsonSerializer.Create(
                new JsonSerializerSettings { Converters = { new Newtonsoft.Json.Converters.StringEnumConverter() } });
            var jObject = JObject.FromObject(order, newtonsoftSerializer);

            Headers headers = new Headers();
            var bytes = await serializer.SerializeAsync(jObject, new SerializationContext(MessageComponentType.Value, testTopic, headers));
            var result = await deserializer.DeserializeAsync(bytes, false, new SerializationContext(MessageComponentType.Value, testTopic, headers));

            var resultOrder = result.ToObject<Order>(newtonsoftSerializer);
            Assert.Equal(OrderStatus.OPEN, resultOrder.Status);
        }

        [Fact]
        public async Task CELFieldTransformWithUnionOfRefs()
        {
            var schemaStr = @"{
                ""type"": ""object"",
                ""properties"": {
                    ""messageType"": {
                        ""type"": ""string""
                    },
                    ""version"": {
                        ""type"": ""string""
                    },
                    ""payload"": {
                        ""type"": ""object"",
                        ""oneOf"": [
                            {
                                ""$ref"": ""#/$defs/authentication_request""
                            },
                            {
                                ""$ref"": ""#/$defs/authentication_status""
                            }
                        ]
                    }
                },
                ""required"": [
                    ""payload"",
                    ""messageType"",
                    ""version""
                ],
                ""$defs"": {
                    ""authentication_request"": {
                        ""properties"": {
                            ""messageId"": {
                                ""type"": ""string"",
                                ""confluent:tags"": [""PII""]
                            },
                            ""timestamp"": {
                                ""type"": ""integer"",
                                ""minimum"": 0
                            },
                            ""requestId"": {
                                ""type"": ""string""
                            }
                        },
                        ""required"": [
                            ""messageId"",
                            ""timestamp""
                        ]
                    },
                    ""authentication_status"": {
                        ""properties"": {
                            ""messageId"": {
                                ""type"": ""string"",
                                ""confluent:tags"": [""PII""]
                            },
                            ""authType"": {
                                ""type"": [
                                    ""string"",
                                    ""null""
                                ]
                            }
                        },
                        ""required"": [
                            ""messageId"",
                            ""authType""
                        ]
                    }
                }
            }";
            var schema = new RegisteredSchema("topic-value", 1, 1, schemaStr, SchemaType.Json, null);
            schema.RuleSet = new RuleSet(new List<Rule>(),
                new List<Rule>
                {
                    new Rule("testCEL", RuleKind.Transform, RuleMode.Write, "CEL_FIELD", null, null,
                        "typeName == 'STRING' ; value + '-suffix'", null, null, false)
                }
            );
            store[schemaStr] = 1;
            subjectStore["topic-value"] = new List<RegisteredSchema> { schema };
            var config = new JsonSerializerConfig
            {
                AutoRegisterSchemas = false,
                UseLatestVersion = true
            };
            var serializer = new JsonSerializer<Message>(schemaRegistryClient, config);
            var deserializer = new JsonDeserializer<Message>(schemaRegistryClient);

            var msg = new Message
            {
                MessageType = "authentication_request",
                Version = "1.0",
                Payload = new Payload
                {
                    MessageId = "12345",
                    Timestamp = 1757410647
                }
            };

            Headers headers = new Headers();
            var bytes = await serializer.SerializeAsync(msg, new SerializationContext(MessageComponentType.Value, testTopic, headers));
            var result = await deserializer.DeserializeAsync(bytes, false, new SerializationContext(MessageComponentType.Value, testTopic, headers));

            Assert.Equal("12345-suffix", result.Payload.MessageId);
        }

        [Fact]
        public async Task CELFieldTransformWithDef()
        {
            var schemaStr = @"{
                ""$schema"" : ""http://json-schema.org/draft-07/schema#"",
                ""additionalProperties"" : false,
                ""definitions"" : {
                    ""Address"" : {
                        ""additionalProperties"" : false,
                        ""properties"" : {
                            ""DoorNumber"" : {
                                ""type"" : ""integer""
                            },
                            ""DoorPin"" : {
                                ""confluent:tags"" : [ ""PII"" ],
                                ""type"" : ""string""
                            }
                        },
                        ""type"" : ""object""
                    }
                },
                ""properties"" : {
                    ""Address"" : {
                        ""$ref"" : ""#/definitions/Address""
                    },
                    ""Name"" : {
                        ""confluent:tags"" : [ ""PII"" ],
                        ""type"" : ""string""
                    }
                },
                ""title"" : ""Sample Event"",
                ""type"" : ""object""
            }";
            var schema = new RegisteredSchema("topic-value", 1, 1, schemaStr, SchemaType.Json, null);
            schema.RuleSet = new RuleSet(new List<Rule>(),
                new List<Rule>
                {
                    new Rule("testCEL", RuleKind.Transform, RuleMode.Write, "CEL_FIELD", new HashSet<string>
                        {
                            "PII"

                        }, null,
                        "value + '-suffix'", null, null, false)
                }
            );
            store[schemaStr] = 1;
            subjectStore["topic-value"] = new List<RegisteredSchema> { schema }; 
            var config = new JsonSerializerConfig
            {
                AutoRegisterSchemas = false,
                UseLatestVersion = true
            };
            var serializer = new JsonSerializer<JsonPerson>(schemaRegistryClient, config);
            var deserializer = new JsonDeserializer<JsonPerson>(schemaRegistryClient);

            var address = new Address
            {
                DoorNumber = 100,
                DoorPin = "1234"
            };
            var person = new JsonPerson()
            {
                Address = address,
                Name = "bob"
            };

            Headers headers = new Headers();
            var bytes = await serializer.SerializeAsync(person, new SerializationContext(MessageComponentType.Value, testTopic, headers));
            var result = await deserializer.DeserializeAsync(bytes, false, new SerializationContext(MessageComponentType.Value, testTopic, headers));

            Assert.Equal("bob-suffix", result.Name);
            Assert.Equal("1234-suffix", result.Address.DoorPin);
        }

        [Fact]
        public async Task CELFieldTransformWithList()
        {
            var schemaStr = @"{
                ""$schema"" : ""http://json-schema.org/draft-07/schema#"",
                ""additionalProperties"" : false,
                ""definitions"" : {
                    ""Address"" : {
                        ""additionalProperties"" : false,
                        ""properties"" : {
                            ""DoorNumber"" : {
                                ""type"" : ""integer""
                            },
                            ""DoorPin"" : {
                                ""confluent:tags"" : [ ""PII"" ],
                                ""type"" : ""string""
                            }
                        },
                        ""type"" : ""object""
                    }
                },
                ""properties"" : {
                    ""Addresses"" : {
                        ""type"": ""array"",
                        ""items"" : {
                            ""$ref"" : ""#/definitions/Address""
                        }
                    },
                    ""Name"" : {
                        ""confluent:tags"" : [ ""PII"" ],
                        ""type"" : ""string""
                    }
                },
                ""title"" : ""Sample Event"",
                ""type"" : ""object""
            }";
            var schema = new RegisteredSchema("topic-value", 1, 1, schemaStr, SchemaType.Json, null);
            schema.RuleSet = new RuleSet(new List<Rule>(),
                new List<Rule>
                {
                    new Rule("testCEL", RuleKind.Transform, RuleMode.Write, "CEL_FIELD", new HashSet<string>
                        {
                            "PII"

                        }, null,
                        "value + '-suffix'", null, null, false)
                }
            );
            store[schemaStr] = 1;
            subjectStore["topic-value"] = new List<RegisteredSchema> { schema };
            var config = new JsonSerializerConfig
            {
                AutoRegisterSchemas = false,
                UseLatestVersion = true
            };
            var serializer = new JsonSerializer<JsonPersonWithList>(schemaRegistryClient, config);
            var deserializer = new JsonDeserializer<JsonPersonWithList>(schemaRegistryClient);

            var address1 = new Address
            {
                DoorNumber = 100,
                DoorPin = "1234"
            };
            var address2 = new Address
            {
                DoorNumber = 200,
                DoorPin = "5678"
            };
            var person = new JsonPersonWithList()
            {
                Addresses = new List<Address> { address1, address2 },
                Name = "bob"
            };

            Headers headers = new Headers();
            var bytes = await serializer.SerializeAsync(person, new SerializationContext(MessageComponentType.Value, testTopic, headers));
            var result = await deserializer.DeserializeAsync(bytes, false, new SerializationContext(MessageComponentType.Value, testTopic, headers));

            Assert.Equal("bob-suffix", result.Name);
            Assert.Equal("1234-suffix", result.Addresses[0].DoorPin);
            Assert.Equal("5678-suffix", result.Addresses[1].DoorPin);
        }

        [Fact]
        public async Task CELFieldTransformNestedAnyOf()
        {
            var schemaStr = @"{
                ""$schema"": ""http://json-schema.org/draft-07/schema#"",
                ""type"": ""object"",
                ""properties"": {
                    ""pins"": {
                        ""type"": ""object"",
                        ""anyOf"": [
                            {
                                ""properties"": {
                                    ""pin"": {
                                        ""confluent:tags"": [ ""PII"" ],
                                        ""type"": [ ""string"", ""null"" ]
                                    }
                                }
                            },
                            {
                                ""properties"": {
                                    ""npin"": {
                                        ""confluent:tags"": [ ""PII"" ],
                                        ""type"": [ ""string"", ""null"" ]
                                    }
                                }
                            }
                        ]
                    }
                }
            }";
            var schema = new RegisteredSchema("topic-value", 1, 1, schemaStr, SchemaType.Json, null);
            schema.RuleSet = new RuleSet(new List<Rule>(),
                new List<Rule>
                {
                    new Rule("testCEL", RuleKind.Transform, RuleMode.Write, "CEL_FIELD", new HashSet<string>
                        {
                            "PII"
                        }, null,
                        "value + '-suffix'", null, null, false)
                }
            );
            store[schemaStr] = 1;
            subjectStore["topic-value"] = new List<RegisteredSchema> { schema };
            var config = new JsonSerializerConfig
            {
                AutoRegisterSchemas = false,
                UseLatestVersion = true
            };
            var serializer = new JsonSerializer<PinsHolder>(schemaRegistryClient, config);
            var deserializer = new JsonDeserializer<PinsHolder>(schemaRegistryClient);

            var holder = new PinsHolder
            {
                Pins = new Pins
                {
                    Pin = "P123456789",
                    Npin = "NP00012345678"
                }
            };

            Headers headers = new Headers();
            var bytes = await serializer.SerializeAsync(holder, new SerializationContext(MessageComponentType.Value, testTopic, headers));
            var result = await deserializer.DeserializeAsync(bytes, false, new SerializationContext(MessageComponentType.Value, testTopic, headers));

            Assert.Equal("P123456789-suffix", result.Pins.Pin);
            Assert.Equal("NP00012345678-suffix", result.Pins.Npin);
        }

        [Fact]
        public async Task CELFieldTransformSiblingAnyOf()
        {
            var schemaStr = @"{
                ""$schema"": ""http://json-schema.org/draft-07/schema#"",
                ""type"": ""object"",
                ""properties"": {
                    ""pins"": {
                        ""type"": ""object"",
                        ""anyOf"": [
                            { ""required"": [ ""pin"" ] },
                            { ""required"": [ ""npin"" ] }
                        ],
                        ""properties"": {
                            ""pin"": {
                                ""confluent:tags"": [ ""PII"" ],
                                ""type"": [ ""string"", ""null"" ]
                            },
                            ""npin"": {
                                ""confluent:tags"": [ ""PII"" ],
                                ""type"": [ ""string"", ""null"" ]
                            }
                        }
                    }
                }
            }";
            var schema = new RegisteredSchema("topic-value", 1, 1, schemaStr, SchemaType.Json, null);
            schema.RuleSet = new RuleSet(new List<Rule>(),
                new List<Rule>
                {
                    new Rule("testCEL", RuleKind.Transform, RuleMode.Write, "CEL_FIELD", new HashSet<string>
                        {
                            "PII"
                        }, null,
                        "value + '-suffix'", null, null, false)
                }
            );
            store[schemaStr] = 1;
            subjectStore["topic-value"] = new List<RegisteredSchema> { schema };
            var config = new JsonSerializerConfig
            {
                AutoRegisterSchemas = false,
                UseLatestVersion = true
            };
            var serializer = new JsonSerializer<PinsHolder>(schemaRegistryClient, config);
            var deserializer = new JsonDeserializer<PinsHolder>(schemaRegistryClient);

            var holder = new PinsHolder
            {
                Pins = new Pins
                {
                    Pin = "P123456789",
                    Npin = "NP00012345678"
                }
            };

            Headers headers = new Headers();
            var bytes = await serializer.SerializeAsync(holder, new SerializationContext(MessageComponentType.Value, testTopic, headers));
            var result = await deserializer.DeserializeAsync(bytes, false, new SerializationContext(MessageComponentType.Value, testTopic, headers));

            Assert.Equal("P123456789-suffix", result.Pins.Pin);
            Assert.Equal("NP00012345678-suffix", result.Pins.Npin);
        }

        [Fact]
        public async Task CELFieldTransformAllOf()
        {
            var schemaStr = @"{
                ""$schema"": ""http://json-schema.org/draft-07/schema#"",
                ""type"": ""object"",
                ""properties"": {
                    ""pins"": {
                        ""type"": ""object"",
                        ""allOf"": [
                            {
                                ""properties"": {
                                    ""pin"": {
                                        ""confluent:tags"": [ ""PII"" ],
                                        ""type"": [ ""string"", ""null"" ]
                                    }
                                }
                            },
                            {
                                ""properties"": {
                                    ""npin"": {
                                        ""confluent:tags"": [ ""PII"" ],
                                        ""type"": [ ""string"", ""null"" ]
                                    }
                                }
                            }
                        ]
                    }
                }
            }";
            var schema = new RegisteredSchema("topic-value", 1, 1, schemaStr, SchemaType.Json, null);
            schema.RuleSet = new RuleSet(new List<Rule>(),
                new List<Rule>
                {
                    new Rule("testCEL", RuleKind.Transform, RuleMode.Write, "CEL_FIELD", new HashSet<string>
                        {
                            "PII"
                        }, null,
                        "value + '-suffix'", null, null, false)
                }
            );
            store[schemaStr] = 1;
            subjectStore["topic-value"] = new List<RegisteredSchema> { schema };
            var config = new JsonSerializerConfig
            {
                AutoRegisterSchemas = false,
                UseLatestVersion = true
            };
            var serializer = new JsonSerializer<PinsHolder>(schemaRegistryClient, config);
            var deserializer = new JsonDeserializer<PinsHolder>(schemaRegistryClient);

            var holder = new PinsHolder
            {
                Pins = new Pins
                {
                    Pin = "P123456789",
                    Npin = "NP00012345678"
                }
            };

            Headers headers = new Headers();
            var bytes = await serializer.SerializeAsync(holder, new SerializationContext(MessageComponentType.Value, testTopic, headers));
            var result = await deserializer.DeserializeAsync(bytes, false, new SerializationContext(MessageComponentType.Value, testTopic, headers));

            Assert.Equal("P123456789-suffix", result.Pins.Pin);
            Assert.Equal("NP00012345678-suffix", result.Pins.Npin);
        }

        [Fact]
        public async Task CELFieldCondition()
        {
            var schemaStr = @"{
              ""type"": ""object"",
              ""properties"": {
                ""favorite_color"": {
                  ""type"": ""string""
                },
                ""favorite_number"": {
                  ""type"": ""number""
                },
                ""name"": {
                  ""type"": ""string""
                }
              }
            }";
            var schema = new RegisteredSchema("topic-value", 1, 1, schemaStr, SchemaType.Json, null);
            schema.RuleSet = new RuleSet(new List<Rule>(),
                new List<Rule>
                {
                    new Rule("testCEL", RuleKind.Condition, RuleMode.Write, "CEL_FIELD", null, null, 
                        "name == 'name' ; value == 'awesome'", null, null, false)
                }
            );
            store[schemaStr] = 1;
            subjectStore["topic-value"] = new List<RegisteredSchema> { schema }; 
            var config = new JsonSerializerConfig
            {
                AutoRegisterSchemas = false,
                UseLatestVersion = true
            };
            var serializer = new JsonSerializer<Customer>(schemaRegistryClient, config);
            var deserializer = new JsonDeserializer<Customer>(schemaRegistryClient);

            var user = new Customer
            {
                FavoriteColor = "blue",
                FavoriteNumber = 100,
                Name = "awesome"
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
            var schemaStr = @"{
              ""type"": ""object"",
              ""properties"": {
                ""favorite_color"": {
                  ""type"": ""string""
                },
                ""favorite_number"": {
                  ""type"": ""number""
                },
                ""name"": {
                  ""type"": ""string""
                }
              }
            }";
            var schema = new RegisteredSchema("topic-value", 1, 1, schemaStr, SchemaType.Json, null);
            schema.RuleSet = new RuleSet(new List<Rule>(),
                new List<Rule>
                {
                    new Rule("testCEL", RuleKind.Condition, RuleMode.Write, "CEL_FIELD", null, null, 
                        "name == 'name' ; value != 'awesome'", null, null, false)
                }
            );
            store[schemaStr] = 1;
            subjectStore["topic-value"] = new List<RegisteredSchema> { schema }; 
            var config = new JsonSerializerConfig
            {
                AutoRegisterSchemas = false,
                UseLatestVersion = true
            };
            var serializer = new JsonSerializer<Customer>(schemaRegistryClient, config);

            var user = new Customer
            {
                FavoriteColor = "blue",
                FavoriteNumber = 100,
                Name = "awesome"
            };

            Headers headers = new Headers();
            await Assert.ThrowsAnyAsync<Exception>(() => serializer.SerializeAsync(user, new SerializationContext(MessageComponentType.Value, testTopic, headers)));
        }

        [Fact]
        public async Task FieldEncryption()
        {
            var schemaStr = @"{
              ""type"": ""object"",
              ""properties"": {
                ""favorite_color"": {
                  ""type"": ""string""
                },
                ""favorite_number"": {
                  ""type"": ""number""
                },
                ""name"": {
                  ""type"": ""string"",
                  ""confluent:tags"": [ ""PII"" ]
                }
              }
            }";

            var schema = new RegisteredSchema("topic-value", 1, 1, schemaStr, SchemaType.Json, null);
            schema.Metadata = new Metadata(new Dictionary<string, ISet<string>>
                {
                    ["$.name"] = new HashSet<string> { "PII" }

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
            var config = new JsonSerializerConfig
            {
                AutoRegisterSchemas = false,
                UseLatestVersion = true
            };
            config.Set("rules.secret", "mysecret");
            RuleRegistry ruleRegistry = new RuleRegistry();
            IRuleExecutor ruleExecutor = new FieldEncryptionExecutor(dekRegistryClient, clock);
            ruleRegistry.RegisterExecutor(ruleExecutor);
            var serializer = new JsonSerializer<Customer>(schemaRegistryClient, config, null,
                ruleRegistry);
            var deserializer = new JsonDeserializer<Customer>(schemaRegistryClient, null, null,
                ruleRegistry);

            var user = new Customer
            {
                FavoriteColor = "blue",
                FavoriteNumber = 100,
                Name = "awesome"
            };

            Headers headers = new Headers();
            var bytes = await serializer
                .SerializeAsync(user, new SerializationContext(MessageComponentType.Value, testTopic, headers));
            var result = await deserializer.DeserializeAsync(bytes, false,
                new SerializationContext(MessageComponentType.Value, testTopic, headers));

            // The user name has been modified
            Assert.Equal("awesome", result.Name);
            Assert.Equal(user.FavoriteColor, result.FavoriteColor);
            Assert.Equal(user.FavoriteNumber, result.FavoriteNumber);
        }

        private static string VariantSchema(string profileSchema) =>
            "{\"type\": \"object\", \"properties\": {"
            + "\"id\": {\"type\": \"string\"}, \"profile\": " + profileSchema + "}}";

        private RuleRegistry EncryptionRuleRegistry()
        {
            RuleRegistry ruleRegistry = new RuleRegistry();
            ruleRegistry.RegisterExecutor(new FieldEncryptionExecutor(dekRegistryClient, clock));
            return ruleRegistry;
        }

        private async Task<byte[]> SerializeWithEncryption(string schemaStr, string tag, string message)
        {
            var schema = new RegisteredSchema("topic-value", 1, 1, schemaStr, SchemaType.Json, null);
            schema.RuleSet = new RuleSet(new List<Rule>(),
                new List<Rule>
                {
                    // A null tag gives a rule with no tags, which applies to every field.
                    new Rule("encryptPII", RuleKind.Transform, RuleMode.WriteRead, "ENCRYPT",
                        tag == null ? null : new HashSet<string> { tag }, new Dictionary<string, string>
                    {
                        ["encrypt.kek.name"] = "kek1",
                        ["encrypt.kms.type"] = "local-kms",
                        ["encrypt.kms.key.id"] = "mykey"
                    })
                }
            );
            store[schemaStr] = 1;
            subjectStore["topic-value"] = new List<RegisteredSchema> { schema };
            var config = new JsonSerializerConfig
            {
                AutoRegisterSchemas = false,
                UseLatestVersion = true
            };
            config.Set("rules.secret", "mysecret");
            var serializer = new JsonSerializer<JObject>(schemaRegistryClient, config, null, EncryptionRuleRegistry());
            return await serializer.SerializeAsync(JObject.Parse(message),
                new SerializationContext(MessageComponentType.Value, testTopic, new Headers()));
        }

        private async Task<JObject> DeserializeWithEncryption(byte[] bytes)
        {
            var deserializer = new JsonDeserializer<JObject>(schemaRegistryClient, null, null, EncryptionRuleRegistry());
            return await deserializer.DeserializeAsync(bytes, false,
                new SerializationContext(MessageComponentType.Value, testTopic, new Headers()));
        }

        /// <summary>The message as written, without decrypting it.</summary>
        private static JObject WrittenPayload(byte[] bytes) =>
            JObject.Parse(Encoding.UTF8.GetString(new SchemaId(SchemaType.Json).FromBytes(bytes).ToArray()));

        private Task AssertVariantEncryptionRejected(string profileSchema, string profile,
            string tag = "PII") =>
            AssertEncryptionRejected(profileSchema, profile, RuleContext.Type.Any, tag);

        private async Task AssertEncryptionRejected(string profileSchema, string profile,
            RuleContext.Type type, string tag = "PII")
        {
            var e = await Assert.ThrowsAnyAsync<Exception>(() => SerializeWithEncryption(
                VariantSchema(profileSchema), tag, "{\"id\": \"1\", \"profile\": " + profile + "}"));
            var messages = new List<string>();
            for (Exception cause = e; cause != null; cause = cause.InnerException)
            {
                messages.Add(cause.Message);
            }
            Assert.Contains(messages, m => m.Contains($"Type {type} not supported for encryption"));
        }

        /// <summary>Writes the profile, checks whether it went out changed, and reads it back.</summary>
        private async Task AssertProfileRoundTrips(string profileSchema, string profile, bool encrypted)
        {
            string message = "{\"id\": \"1\", \"profile\": " + profile + "}";
            var bytes = await SerializeWithEncryption(VariantSchema(profileSchema), "PII", message);
            Assert.Equal(encrypted, !JToken.DeepEquals(JObject.Parse(message), WrittenPayload(bytes)));
            Assert.True(JToken.DeepEquals(JObject.Parse(message), await DeserializeWithEncryption(bytes)));
        }

        [Fact]
        public async Task FieldEncryptionVariant()
        {
            await AssertVariantEncryptionRejected("{\"confluent:tags\": [\"PII\"]}", "{\"name\": \"alice\"}");
        }

        [Fact]
        public async Task FieldEncryptionUntaggedVariant()
        {
            await AssertVariantEncryptionRejected("{}", "{\"name\": \"alice\"}", null);
        }

        [Fact]
        public async Task FieldEncryptionNullableVariant()
        {
            // The nullable shape Flink emits for VARIANT
            string schema = "{\"anyOf\": [{\"type\": \"null\"}, {}], \"confluent:tags\": [\"PII\"]}";
            foreach (string profile in new[] { "{\"ssn\": \"123-45-6789\"}", "\"123-45-6789\"", "42", "[1]" })
            {
                await AssertVariantEncryptionRejected(schema, profile);
            }
        }

        [Fact]
        public async Task FieldEncryptionVariantInTaggedObject()
        {
            // {} takes the enclosing object's tag, as in the Java client
            await AssertVariantEncryptionRejected(
                "{\"type\": \"object\", \"confluent:tags\": [\"PII\"], \"properties\": "
                + "{\"name\": {\"type\": \"string\"}, \"extra\": {}}}",
                "{\"name\": \"bob\", \"extra\": {\"ssn\": \"123-45-6789\"}}");
        }

        [Fact]
        public async Task FieldEncryptionVariantInTaggedArray()
        {
            await AssertVariantEncryptionRejected(
                "{\"type\": \"array\", \"confluent:tags\": [\"PII\"], \"items\": {}}",
                "[{\"ssn\": \"123-45-6789\"}]");
        }

        [Fact]
        public async Task FieldEncryptionVariantInCombined()
        {
            await AssertVariantEncryptionRejected(
                "{\"anyOf\": [{}, {\"type\": \"string\"}], \"confluent:tags\": [\"PII\"]}",
                "{\"ssn\": \"123-45-6789\"}");
        }

        [Fact]
        public async Task FieldEncryptionVariantAllOfNotNull()
        {
            // Neither conjunct gives a type, so the field is still a variant
            await AssertVariantEncryptionRejected(
                "{\"allOf\": [{}, {\"not\": {\"type\": \"null\"}}], \"confluent:tags\": [\"PII\"]}",
                "{\"ssn\": \"123-45-6789\"}");
        }

        [Fact]
        public async Task FieldEncryptionEmptyConjunct()
        {
            string message = "{\"id\": \"1\", \"profile\": \"secret\"}";
            var bytes = await SerializeWithEncryption(VariantSchema(
                "{\"allOf\": [{}, {\"type\": \"string\"}], \"confluent:tags\": [\"PII\"]}"), "PII", message);
            Assert.NotEqual("secret", (string)WrittenPayload(bytes)["profile"]);
            Assert.True(JToken.DeepEquals(JObject.Parse(message), await DeserializeWithEncryption(bytes)));
        }

        [Fact]
        public async Task FieldEncryptionEmptyConjunctByReference()
        {
            string schemaStr = "{\"type\": \"object\", \"definitions\": {\"Any\": {}}, "
                + "\"properties\": {\"id\": {\"type\": \"string\"}, \"profile\": "
                + "{\"allOf\": [{\"$ref\": \"#/definitions/Any\"}, {\"type\": \"string\"}], "
                + "\"confluent:tags\": [\"PII\"]}}}";
            string message = "{\"id\": \"1\", \"profile\": \"secret\"}";
            var bytes = await SerializeWithEncryption(schemaStr, "PII", message);
            Assert.NotEqual("secret", (string)WrittenPayload(bytes)["profile"]);
            Assert.True(JToken.DeepEquals(JObject.Parse(message), await DeserializeWithEncryption(bytes)));
        }

        [Fact]
        public async Task FieldEncryptionVariantNullAllowed()
        {
            string message = "{\"id\": \"1\", \"profile\": null}";
            var bytes = await SerializeWithEncryption(
                VariantSchema("{\"confluent:tags\": [\"PII\"]}"), "PII", message);
            Assert.True(JToken.DeepEquals(JObject.Parse(message), await DeserializeWithEncryption(bytes)));
        }

        [Fact]
        public async Task FieldEncryptionVariantWithOtherTagAllowed()
        {
            string message = "{\"id\": \"1\", \"profile\": {\"ssn\": \"123-45-6789\"}}";
            var bytes = await SerializeWithEncryption(
                VariantSchema("{\"confluent:tags\": [\"PII\"]}"), "PII2", message);
            Assert.True(JToken.DeepEquals(JObject.Parse(message), WrittenPayload(bytes)));
            Assert.True(JToken.DeepEquals(JObject.Parse(message), await DeserializeWithEncryption(bytes)));
        }

        [Fact]
        public async Task FieldEncryptionMinLengthString()
        {
            // A string keyword types a string value as a string; any other value stays Any
            string schema = "{\"minLength\": 3, \"confluent:tags\": [\"PII\"]}";
            await AssertProfileRoundTrips(schema, "\"secret\"", true);
            await AssertVariantEncryptionRejected(schema, "{\"ssn\": \"secret\"}");
            await AssertVariantEncryptionRejected(schema, "42");
            await AssertVariantEncryptionRejected(schema, "[\"secret\"]");
        }

        [Fact]
        public async Task FieldEncryptionFormatString()
        {
            string schema = "{\"format\": \"email\", \"confluent:tags\": [\"PII\"]}";
            await AssertProfileRoundTrips(schema, "\"secret@x.io\"", true);
            await AssertVariantEncryptionRejected(schema, "42");
        }

        [Fact]
        public async Task FieldEncryptionPatternString()
        {
            // The written payload is validated with the ciphertext in it, so the pattern admits both
            await AssertProfileRoundTrips("{\"pattern\": \"^.+$\", \"confluent:tags\": [\"PII\"]}", "\"secret\"", true);
        }

        [Fact]
        public async Task FieldEncryptionMaxLengthString()
        {
            // As for a pattern: the bound admits the ciphertext too
            await AssertProfileRoundTrips("{\"maxLength\": 100, \"confluent:tags\": [\"PII\"]}", "\"secret\"", true);
        }

        [Fact]
        public async Task FieldEncryptionMixedKeywordsString()
        {
            // A string keyword counts alongside others
            string schema = "{\"minLength\": 3, \"minimum\": 1, \"confluent:tags\": [\"PII\"]}";
            await AssertProfileRoundTrips(schema, "\"secret\"", true);
            await AssertVariantEncryptionRejected(schema, "42");
        }

        [Fact]
        public async Task FieldEncryptionMinItemsString()
        {
            // No string keyword, so a string stays Any
            await AssertVariantEncryptionRejected("{\"minItems\": 1, \"confluent:tags\": [\"PII\"]}", "\"secret\"");
        }

        /// <summary>Reads the bytes back with the profile's schema replaced, decrypting it once at most.</summary>
        private async Task<JObject> DeserializeWithProfileSchema(string profileSchema, byte[] bytes)
        {
            var schema = new RegisteredSchema("topic-value", 1, 1, VariantSchema(profileSchema), SchemaType.Json, null);
            schema.RuleSet = subjectStore["topic-value"][0].RuleSet;
            subjectStore["topic-value"] = new List<RegisteredSchema> { schema };
            return await DeserializeWithEncryption(bytes);
        }

        [Fact]
        public async Task FieldEncryptionMinItemsVariant()
        {
            await AssertVariantEncryptionRejected("{\"minItems\": 1, \"confluent:tags\": [\"PII\"]}", "[\"secret\"]");
        }

        [Fact]
        public async Task FieldEncryptionTypelessContainer()
        {
            // Properties make a schema typed: its tagged string property is encrypted
            string message = "{\"id\": \"1\", \"profile\": {\"name\": \"secret\"}}";
            var bytes = await SerializeWithEncryption(VariantSchema(
                "{\"properties\": {\"name\": {\"type\": \"string\", \"confluent:tags\": [\"PII\"]}}}"), "PII", message);
            Assert.NotEqual("secret", (string)WrittenPayload(bytes)["profile"]["name"]);
            Assert.True(JToken.DeepEquals(JObject.Parse(message), await DeserializeWithEncryption(bytes)));
        }

        [Fact]
        public async Task FieldEncryptionValueConstrainedConjunct()
        {
            string message = "{\"id\": \"1\", \"profile\": \"secret\"}";
            var bytes = await SerializeWithEncryption(VariantSchema(
                "{\"allOf\": [{\"minLength\": 3}, {\"type\": \"string\"}], \"confluent:tags\": [\"PII\"]}"), "PII", message);
            Assert.NotEqual("secret", (string)WrittenPayload(bytes)["profile"]);
            Assert.True(JToken.DeepEquals(JObject.Parse(message), await DeserializeWithEncryption(bytes)));
            // Encrypted once: a single decryption under a plain string schema gives the string back
            Assert.True(JToken.DeepEquals(JObject.Parse(message), await DeserializeWithProfileSchema(
                "{\"type\": \"string\", \"confluent:tags\": [\"PII\"]}", bytes)));
        }

        [Fact]
        public async Task FieldEncryptionArrayWithoutItems()
        {
            // No items schema is the same as items: {}
            string schema = "{\"type\": \"array\", \"confluent:tags\": [\"PII\"]}";
            await AssertVariantEncryptionRejected(schema, "[\"secret\"]");
            await AssertProfileRoundTrips(schema, "[]", false);
        }

        [Fact]
        public async Task FieldEncryptionTupleArray()
        {
            // A tuple is not walked: a rule gets it whole, and ENCRYPT rejects an Array
            string schema = "{\"type\": \"array\", \"items\": [{\"type\": \"string\"}], \"confluent:tags\": [\"PII\"]}";
            await AssertEncryptionRejected(schema, "[\"secret\"]", RuleContext.Type.Array);
            await AssertProfileRoundTrips(schema, "[]", false);
        }

        [Fact]
        public async Task FieldEncryptionPrefixItemsTuple()
        {
            await AssertEncryptionRejected(
                "{\"type\": \"array\", \"prefixItems\": [{\"type\": \"string\"}], \"confluent:tags\": [\"PII\"]}",
                "[\"secret\"]", RuleContext.Type.Array);
        }

        [Fact]
        public async Task FieldEncryptionUntaggedTuple()
        {
            // The rule's tag does not match, so the tuple is returned exactly as given
            await AssertProfileRoundTrips("{\"type\": \"array\", \"items\": [{\"type\": \"array\", \"items\": "
                + "{\"type\": \"string\"}}, {}, {\"type\": \"object\"}]}", "[[\"a\", \"b\"], null, {\"k\": 1}]", false);
        }

        [Fact]
        public async Task FieldEncryptionAdditionalItemsWithoutTuple()
        {
            // additionalItems is not consulted, so the element has no schema and is Any
            await AssertVariantEncryptionRejected(
                "{\"type\": \"array\", \"additionalItems\": {\"type\": \"string\"}, \"confluent:tags\": [\"PII\"]}", "[42]");
        }

        [Fact]
        public async Task FieldEncryptionObjectWithoutProperties()
        {
            // No property is declared to walk, so the object is handed over whole, as a Record
            string schema = "{\"type\": \"object\", \"confluent:tags\": [\"PII\"]}";
            await AssertEncryptionRejected(schema, "{\"ssn\": \"secret\"}", RuleContext.Type.Record);
            await AssertProfileRoundTrips(schema, "{}", false);
        }

        [Fact]
        public async Task FieldEncryptionMapOfStrings()
        {
            await AssertEncryptionRejected(
                "{\"type\": \"object\", \"additionalProperties\": {\"type\": \"string\"}, \"confluent:tags\": [\"PII\"]}",
                "{\"k\": \"secret\"}", RuleContext.Type.Record);
        }

        [Fact]
        public async Task FieldEncryptionConstraintOnlyArrayConjunct()
        {
            // A conjunct with only a constraint is skipped when another declares the items: the
            // boolean item is reached and rejected as such, not the whole array as Any
            await AssertEncryptionRejected(
                "{\"allOf\": [{\"minItems\": 1}, {\"type\": \"array\", \"items\": {\"type\": \"boolean\"}}], "
                + "\"confluent:tags\": [\"PII\"]}", "[true]", RuleContext.Type.Boolean);
        }

        [Fact]
        public async Task FieldEncryptionConstraintOnlyObjectConjunct()
        {
            // A conjunct with only a constraint is skipped when another declares the properties.
            // street carries the tag itself: an object's tag does not reach its properties here.
            string schemaStr = "{\"type\": \"object\", \"definitions\": {\"Address\": "
                + "{\"type\": \"object\", \"properties\": {\"street\": {\"type\": \"string\", "
                + "\"confluent:tags\": [\"PII\"]}}}}, "
                + "\"properties\": {\"id\": {\"type\": \"string\"}, \"profile\": "
                + "{\"allOf\": [{\"$ref\": \"#/definitions/Address\"}, {\"required\": [\"street\"]}], "
                + "\"confluent:tags\": [\"PII\"]}}}";
            string message = "{\"id\": \"1\", \"profile\": {\"street\": \"secret\"}}";
            var bytes = await SerializeWithEncryption(schemaStr, "PII", message);
            Assert.NotEqual("secret", (string)WrittenPayload(bytes)["profile"]["street"]);
            Assert.True(JToken.DeepEquals(JObject.Parse(message), await DeserializeWithEncryption(bytes)));
        }

        [Fact]
        public async Task FieldEncryptionTypelessPropertiesString()
        {
            // Typeless properties say nothing about a value that is not an object
            await AssertVariantEncryptionRejected(
                "{\"properties\": {\"name\": {\"type\": \"string\"}}, \"confluent:tags\": [\"PII\"]}", "\"secret\"");
        }

        /// <summary>Writes "secret" and checks it is encrypted exactly once and round-trips.</summary>
        private async Task AssertEncryptedOnce(string profileSchema)
        {
            await AssertProfileRoundTrips(profileSchema, "\"secret\"", true);
            string message = "{\"id\": \"1\", \"profile\": \"secret\"}";
            var bytes = await SerializeWithEncryption(VariantSchema(profileSchema), "PII", message);
            Assert.True(JToken.DeepEquals(JObject.Parse(message), await DeserializeWithProfileSchema(
                "{\"type\": \"string\", \"confluent:tags\": [\"PII\"]}", bytes)));
        }

        [Fact]
        public async Task FieldEncryptionStringWithNot()
        {
            // NJsonSchema ignores const, so not {"const": ...} would reject every value; enum stands in
            await AssertEncryptedOnce("{\"type\": \"string\", \"not\": {\"enum\": [\"x\"]}, \"confluent:tags\": [\"PII\"]}");
        }

        [Fact]
        public async Task FieldEncryptionStringWithIf()
        {
            await AssertEncryptedOnce("{\"type\": \"string\", \"if\": {\"minLength\": 1}, \"then\": {\"maxLength\": 100}, "
                + "\"confluent:tags\": [\"PII\"]}");
        }

        [Fact]
        public async Task FieldEncryptionAllOfWithNot()
        {
            // A not conjunct stays skipped when another conjunct is concrete
            await AssertEncryptedOnce("{\"allOf\": [{\"type\": \"string\"}, {\"not\": {\"enum\": [\"x\"]}}], "
                + "\"confluent:tags\": [\"PII\"]}");
        }

        [Fact]
        public async Task FieldEncryptionAnyOfWithNotString()
        {
            await AssertEncryptedOnce("{\"anyOf\": [{\"type\": \"string\"}, {\"not\": {\"type\": \"string\"}}], "
                + "\"confluent:tags\": [\"PII\"]}");
        }

        [Fact]
        public async Task FieldEncryptionAnyOfWithNotEnum()
        {
            // Both branches are valid; the untyped one is skipped, as another is concrete.
            // enum stands in for const, which NJsonSchema ignores.
            await AssertEncryptedOnce("{\"anyOf\": [{\"type\": \"string\"}, {\"not\": {\"enum\": [\"x\"]}}], "
                + "\"confluent:tags\": [\"PII\"]}");
        }

        // Untagged arrays and objects under a rule with another tag: written and read back exactly
        [Theory]
        [InlineData("{\"type\":\"array\"}", "[1, null, \"x\"]")]
        [InlineData("{\"type\":\"array\",\"items\":[{\"type\":\"string\"},{}]}", "[\"a\", null]")]
        [InlineData("{\"type\":\"array\",\"items\":[{\"type\":\"array\",\"items\":{\"type\":\"string\"}}]}", "[[\"a\",\"b\"]]")]
        [InlineData("{\"type\":\"array\",\"items\":{\"type\":\"array\",\"items\":{\"type\":\"string\"}}}", "[[\"a\",\"b\"]]")]
        [InlineData("{\"type\":\"array\",\"items\":{\"type\":[\"string\",\"null\"]}}", "[\"a\", null]")]
        [InlineData("{\"type\":\"array\"}", "[{\"k\":[1,2]}, [3,[4]], 1.5, true]")]
        [InlineData("{\"type\":\"object\"}", "{\"a\":null,\"b\":[1,null],\"c\":{\"d\":\"x\"}}")]
        public async Task FieldEncryptionUntaggedContainerUnchanged(string profileSchema, string profile)
        {
            await AssertProfileRoundTrips(profileSchema, profile, false);
        }

        /// <summary>
        ///     Writes the profile, checks it went out changed and round-trips, and that one decryption
        ///     under the given plain schema gives it back, so it was encrypted once.
        /// </summary>
        private async Task AssertEncryptedOnceAs(string profileSchema, string profile, string plainSchema)
        {
            await AssertProfileRoundTrips(profileSchema, profile, true);
            string message = "{\"id\": \"1\", \"profile\": " + profile + "}";
            var bytes = await SerializeWithEncryption(VariantSchema(profileSchema), "PII", message);
            Assert.True(JToken.DeepEquals(JObject.Parse(message), await DeserializeWithProfileSchema(plainSchema, bytes)));
        }

        [Fact]
        public async Task FieldEncryptionArrayOfStrings()
        {
            await AssertEncryptedOnceAs(
                "{\"anyOf\": [{\"type\": \"array\", \"items\": {\"type\": \"string\"}}, {\"minItems\": 1}], \"confluent:tags\": [\"PII\"]}",
                "[\"secret\"]",
                "{\"type\": \"array\", \"items\": {\"type\": \"string\"}, \"confluent:tags\": [\"PII\"]}");
        }

        [Fact]
        public async Task FieldEncryptionNestedArrayOfStrings()
        {
            string schema = "{\"type\": \"array\", \"items\": {\"type\": \"array\", \"items\": {\"type\": \"string\"}}, "
                + "\"confluent:tags\": [\"PII\"]}";
            string message = "{\"id\": \"1\", \"profile\": [[\"a\", \"b\"]]}";
            var bytes = await SerializeWithEncryption(VariantSchema(schema), "PII", message);
            var written = WrittenPayload(bytes)["profile"][0];
            Assert.NotEqual("a", (string)written[0]);
            Assert.NotEqual("b", (string)written[1]);
            Assert.True(JToken.DeepEquals(JObject.Parse(message), await DeserializeWithEncryption(bytes)));
        }

        [Fact]
        public async Task FieldEncryptionAnyOfArrayWithoutItems()
        {
            // The branch with no items is skipped, as another valid branch is concrete
            await AssertEncryptedOnceAs(
                "{\"anyOf\": [{\"type\": \"array\", \"items\": {\"type\": \"string\"}}, {\"type\": \"array\"}], \"confluent:tags\": [\"PII\"]}",
                "[\"secret\"]",
                "{\"type\": \"array\", \"items\": {\"type\": \"string\"}, \"confluent:tags\": [\"PII\"]}");
        }

        [Fact]
        public async Task FieldEncryptionAnyOfStringOrObject()
        {
            await AssertEncryptedOnce("{\"anyOf\": [{\"type\": \"string\"}, {\"type\": \"object\"}], \"confluent:tags\": [\"PII\"]}");
        }

        [Fact]
        public async Task FieldEncryptionAnyOfStringOrEmpty()
        {
            // An explicit {} branch is never skipped, so the value is still rejected as Any
            await AssertVariantEncryptionRejected(
                "{\"anyOf\": [{\"type\": \"string\"}, {}], \"confluent:tags\": [\"PII\"]}", "\"secret\"");
        }

        [Fact]
        public async Task FieldEncryptionNestedAllOfWithoutConcreteMember()
        {
            // The nested allOf has no concrete member, so the outer allOf skips it
            await AssertEncryptedOnce("{\"allOf\": [{\"type\": \"string\"}, {\"allOf\": [{\"not\": {\"enum\": [\"x\"]}}, "
                + "{\"minItems\": 1}]}], \"confluent:tags\": [\"PII\"]}");
        }

        [Fact]
        public async Task FieldEncryptionSelfReferencingConjunct()
        {
            // A schema referring back to itself is not concrete, and deciding so terminates. NJsonSchema's
            // validator refuses such a schema ("Cyclic references detected"), so validation is off.
            string schemaStr = "{\"type\": \"object\", \"definitions\": {\"r\": {\"allOf\": [{\"$ref\": \"#/definitions/r\"}]}}, "
                + "\"properties\": {\"id\": {\"type\": \"string\"}, \"profile\": "
                + "{\"allOf\": [{\"type\": \"string\"}, {\"$ref\": \"#/definitions/r\"}], \"confluent:tags\": [\"PII\"]}}}";
            var schema = new RegisteredSchema("topic-value", 1, 1, schemaStr, SchemaType.Json, null);
            schema.RuleSet = new RuleSet(new List<Rule>(), new List<Rule>
            {
                new Rule("encryptPII", RuleKind.Transform, RuleMode.WriteRead, "ENCRYPT", new HashSet<string> { "PII" },
                    new Dictionary<string, string>
                    {
                        ["encrypt.kek.name"] = "kek1",
                        ["encrypt.kms.type"] = "local-kms",
                        ["encrypt.kms.key.id"] = "mykey"
                    })
            });
            store[schemaStr] = 1;
            subjectStore["topic-value"] = new List<RegisteredSchema> { schema };
            var config = new JsonSerializerConfig { AutoRegisterSchemas = false, UseLatestVersion = true, Validate = false };
            config.Set("rules.secret", "mysecret");
            var serializer = new JsonSerializer<JObject>(schemaRegistryClient, config, null, EncryptionRuleRegistry());
            var deserializer = new JsonDeserializer<JObject>(schemaRegistryClient,
                new JsonDeserializerConfig { Validate = false }, null, EncryptionRuleRegistry());

            string message = "{\"id\": \"1\", \"profile\": \"secret\"}";
            var context = new SerializationContext(MessageComponentType.Value, testTopic, new Headers());
            var bytes = await serializer.SerializeAsync(JObject.Parse(message), context);
            Assert.NotEqual("secret", (string)WrittenPayload(bytes)["profile"]);
            Assert.True(JToken.DeepEquals(JObject.Parse(message), await deserializer.DeserializeAsync(bytes, false, context)));
        }

        [Fact]
        public async Task FieldEncryptionNestedEmptyBranch()
        {
            // A {} nested in an anyOf branch is still reached, so the object is rejected as Any
            await AssertVariantEncryptionRejected(
                "{\"anyOf\": [{\"type\": \"object\", \"properties\": {\"label\": {\"type\": \"string\"}}}, "
                + "{\"anyOf\": [{}, {\"not\": {\"type\": \"null\"}}]}], \"confluent:tags\": [\"PII\"]}",
                "{\"label\": \"public\", \"ssn\": \"123-45-6789\"}");
        }

        [Fact]
        public async Task FieldEncryptionNestedEmptyConjunct()
        {
            // A {} nested in an allOf conjunct is still reached; only a direct {} conjunct is skipped
            await AssertVariantEncryptionRejected(
                "{\"allOf\": [{\"type\": \"string\"}, {\"allOf\": [{}]}], \"confluent:tags\": [\"PII\"]}", "\"secret\"");
        }

        [Fact]
        public async Task FieldEncryptionAnyOfObjectOrEmpty()
        {
            await AssertVariantEncryptionRejected(
                "{\"anyOf\": [{\"type\": \"object\", \"properties\": {\"label\": {\"type\": \"string\"}}}, {}], "
                + "\"confluent:tags\": [\"PII\"]}",
                "{\"label\": \"public\", \"ssn\": \"123-45-6789\"}");
        }

        [Fact]
        public async Task FieldEncryptionReferencedVariantInTaggedObject()
        {
            // A $ref to {} takes the enclosing object's tag, as a plain {} does; a null passes
            string schemaStr = "{\"type\": \"object\", \"definitions\": {\"Any\": {}}, \"properties\": {"
                + "\"id\": {\"type\": \"string\"}, \"profile\": {\"type\": \"object\", \"confluent:tags\": [\"PII\"], "
                + "\"properties\": {\"extra\": {\"$ref\": \"#/definitions/Any\"}}}}}";
            var e = await Assert.ThrowsAnyAsync<Exception>(() => SerializeWithEncryption(schemaStr, "PII",
                "{\"id\": \"1\", \"profile\": {\"extra\": {\"ssn\": \"secret\"}}}"));
            var messages = new List<string>();
            for (Exception cause = e; cause != null; cause = cause.InnerException)
            {
                messages.Add(cause.Message);
            }
            Assert.Contains(messages, m => m.Contains("Type Any not supported for encryption"));

            string message = "{\"id\": \"1\", \"profile\": {\"extra\": null}}";
            var bytes = await SerializeWithEncryption(schemaStr, "PII", message);
            Assert.True(JToken.DeepEquals(JObject.Parse(message), await DeserializeWithEncryption(bytes)));
        }

        [Fact]
        public async Task FieldEncryptionItemsBesideAllOfConstraint()
        {
            // The node's own items count as concrete, so the constraint-only conjunct is skipped
            await AssertEncryptedOnceAs(
                "{\"type\": \"array\", \"items\": {\"type\": \"string\"}, \"allOf\": [{\"minItems\": 1}], \"confluent:tags\": [\"PII\"]}",
                "[\"secret\"]",
                "{\"type\": \"array\", \"items\": {\"type\": \"string\"}, \"confluent:tags\": [\"PII\"]}");
        }

        [Fact]
        public async Task FieldEncryptionItemsBesideAnyOfConstraint()
        {
            await AssertEncryptedOnceAs(
                "{\"type\": \"array\", \"items\": {\"type\": \"string\"}, \"anyOf\": [{\"minItems\": 1}], \"confluent:tags\": [\"PII\"]}",
                "[\"secret\"]",
                "{\"type\": \"array\", \"items\": {\"type\": \"string\"}, \"confluent:tags\": [\"PII\"]}");
        }

        [Fact]
        public async Task FieldEncryptionUntaggedPropertiesBesideAnyOfConstraint()
        {
            // An untagged rule: id and pin are each encrypted once, the required-only branch skipped
            string message = "{\"id\": \"1\", \"profile\": {\"pin\": \"secret\"}}";
            var bytes = await SerializeWithEncryption(VariantSchema("{\"type\": \"object\", \"anyOf\": [{\"required\": [\"pin\"]}], "
                + "\"properties\": {\"pin\": {\"type\": \"string\"}}}"), null, message);
            var written = WrittenPayload(bytes);
            Assert.NotEqual("1", (string)written["id"]);
            Assert.NotEqual("secret", (string)written["profile"]["pin"]);
            Assert.True(JToken.DeepEquals(JObject.Parse(message), await DeserializeWithEncryption(bytes)));
            // Once each: a single decryption under a plain schema gives both back
            Assert.True(JToken.DeepEquals(JObject.Parse(message), await DeserializeWithProfileSchema(
                "{\"type\": \"object\", \"properties\": {\"pin\": {\"type\": \"string\"}}}", bytes)));
        }

        [Fact]
        public async Task FieldEncryptionItemsBesideEmptyConjunct()
        {
            // A direct {} conjunct is not skipped for the node's own items, so the value is Any
            await AssertVariantEncryptionRejected(
                "{\"type\": \"array\", \"items\": {\"type\": \"string\"}, \"allOf\": [{}], \"confluent:tags\": [\"PII\"]}",
                "[\"secret\"]");
        }

        [Fact]
        public async Task FieldEncryptionPropertiesBesideConstraintOnString()
        {
            // Own properties count only for an object, so the minLength conjunct types the string
            await AssertEncryptedOnce("{\"allOf\": [{\"minLength\": 1}], \"properties\": {\"x\": {\"type\": \"string\"}}, "
                + "\"confluent:tags\": [\"PII\"]}");
        }

        [Fact]
        public async Task FieldEncryptionItemsBesideConstraintOnString()
        {
            // Own items count only for an array, so the minLength branch types the string
            await AssertEncryptedOnce("{\"anyOf\": [{\"minLength\": 1}], \"items\": {\"type\": \"string\"}, "
                + "\"confluent:tags\": [\"PII\"]}");
        }

        private const string VariantAndStringSchema = "{\"type\": \"object\", \"properties\": {"
            + "\"name\": {\"type\": \"string\"}, \"extra\": {\"confluent:tags\": [\"PII\"]}}}";

        /// <summary>Writes the message under one CEL or CEL_FIELD rule, returning the bytes written.</summary>
        private async Task<byte[]> SerializeWithRule(string schemaStr, Rule rule, string message)
        {
            var schema = new RegisteredSchema("topic-value", 1, 1, schemaStr, SchemaType.Json, null);
            schema.RuleSet = new RuleSet(new List<Rule>(), new List<Rule> { rule });
            store[schemaStr] = 1;
            subjectStore["topic-value"] = new List<RegisteredSchema> { schema };
            var config = new JsonSerializerConfig
            {
                AutoRegisterSchemas = false,
                UseLatestVersion = true
            };
            var serializer = new JsonSerializer<JObject>(schemaRegistryClient, config);
            return await serializer.SerializeAsync(JObject.Parse(message),
                new SerializationContext(MessageComponentType.Value, testTopic, new Headers()));
        }

        private async Task<JObject> DeserializeJObject(byte[] bytes)
        {
            var deserializer = new JsonDeserializer<JObject>(schemaRegistryClient);
            return await deserializer.DeserializeAsync(bytes, false,
                new SerializationContext(MessageComponentType.Value, testTopic, new Headers()));
        }

        [Fact]
        public async Task CELFieldTransformVariantUnchanged()
        {
            // The expression would fail on an object if it ran: an Any field is skipped
            var rule = new Rule("testCEL", RuleKind.Transform, RuleMode.Write, "CEL_FIELD",
                new HashSet<string> { "PII" }, null, "value + '-suffix'", null, null, false);
            foreach (string extra in new[] { "{\"name\": \"bob\"}", "\"bob\"", "42" })
            {
                string message = "{\"name\": \"awesome\", \"extra\": " + extra + "}";
                var bytes = await SerializeWithRule(VariantAndStringSchema, rule, message);
                Assert.True(JToken.DeepEquals(JObject.Parse(message), WrittenPayload(bytes)));
                Assert.True(JToken.DeepEquals(JObject.Parse(message), await DeserializeJObject(bytes)));
            }
        }

        [Fact]
        public async Task CELFieldConditionVariantSkipped()
        {
            // An Any field is skipped, not evaluated, so a condition that is false for it passes
            var rule = new Rule("testCEL", RuleKind.Condition, RuleMode.Write, "CEL_FIELD",
                new HashSet<string> { "PII" }, null, "value == 'never'", null, null, false);
            foreach (string extra in new[] { "{\"name\": \"bob\"}", "\"bob\"", "42" })
            {
                string message = "{\"name\": \"awesome\", \"extra\": " + extra + "}";
                var bytes = await SerializeWithRule(VariantAndStringSchema, rule, message);
                Assert.True(JToken.DeepEquals(JObject.Parse(message), await DeserializeJObject(bytes)));
            }

            // The same rule on a tagged string field is evaluated, and fails the write
            string taggedString = "{\"type\": \"object\", \"properties\": {"
                + "\"extra\": {\"type\": \"string\", \"confluent:tags\": [\"PII\"]}}}";
            var e = await Assert.ThrowsAnyAsync<Exception>(() => SerializeWithRule(taggedString, rule,
                "{\"extra\": \"bob\"}"));
            Assert.IsType<RuleConditionException>(e.InnerException);
        }

        [Fact]
        public async Task CELFieldTransformUntaggedSkipsVariant()
        {
            // The string field is transformed; the {} field holding a string is not
            var rule = new Rule("testCEL", RuleKind.Transform, RuleMode.Write, "CEL_FIELD", null, null,
                "value + '-suffix'", null, null, false);
            var bytes = await SerializeWithRule(VariantAndStringSchema, rule,
                "{\"name\": \"awesome\", \"extra\": \"bob\"}");
            var expected = JObject.Parse("{\"name\": \"awesome-suffix\", \"extra\": \"bob\"}");
            Assert.True(JToken.DeepEquals(expected, WrittenPayload(bytes)));
            Assert.True(JToken.DeepEquals(expected, await DeserializeJObject(bytes)));
        }

        [Fact]
        public async Task CELFieldTransformUntaggedSkipsObjectWithoutProperties()
        {
            // The object is handed over whole, as a Record, which CEL_FIELD skips
            string schemaStr = "{\"type\": \"object\", \"properties\": {"
                + "\"name\": {\"type\": \"string\"}, \"extra\": {\"type\": \"object\"}}}";
            var rule = new Rule("testCEL", RuleKind.Transform, RuleMode.Write, "CEL_FIELD", null, null,
                "value + '-suffix'", null, null, false);
            var bytes = await SerializeWithRule(schemaStr, rule, "{\"name\": \"awesome\", \"extra\": {\"a\": \"b\"}}");
            var expected = JObject.Parse("{\"name\": \"awesome-suffix\", \"extra\": {\"a\": \"b\"}}");
            Assert.True(JToken.DeepEquals(expected, WrittenPayload(bytes)));
            Assert.True(JToken.DeepEquals(expected, await DeserializeJObject(bytes)));
        }

        [Fact]
        public async Task CELFieldTransformStringKeyword()
        {
            // A string under a string keyword is a string to CEL_FIELD; an object is skipped
            string schemaStr = "{\"type\": \"object\", \"properties\": {"
                + "\"extra\": {\"minLength\": 3, \"confluent:tags\": [\"PII\"]}}}";
            var rule = new Rule("testCEL", RuleKind.Transform, RuleMode.Write, "CEL_FIELD",
                new HashSet<string> { "PII" }, null, "value + '-x'", null, null, false);
            var bytes = await SerializeWithRule(schemaStr, rule, "{\"extra\": \"bob\"}");
            Assert.True(JToken.DeepEquals(JObject.Parse("{\"extra\": \"bob-x\"}"), WrittenPayload(bytes)));
            bytes = await SerializeWithRule(schemaStr, rule, "{\"extra\": {\"name\": \"bob\"}}");
            Assert.True(JToken.DeepEquals(JObject.Parse("{\"extra\": {\"name\": \"bob\"}}"), WrittenPayload(bytes)));
        }

        [Fact]
        public async Task PayloadEncryption()
        {
            var schemaStr = @"{
              ""type"": ""object"",
              ""properties"": {
                ""favorite_color"": {
                  ""type"": ""string""
                },
                ""favorite_number"": {
                  ""type"": ""number""
                },
                ""name"": {
                  ""type"": ""string"",
                  ""confluent:tags"": [ ""PII"" ]
                }
              }
            }";

            var schema = new RegisteredSchema("topic-value", 1, 1, schemaStr, SchemaType.Json, null);
            schema.Metadata = new Metadata(new Dictionary<string, ISet<string>>
                {
                    ["$.name"] = new HashSet<string> { "PII" }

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
            var config = new JsonSerializerConfig
            {
                AutoRegisterSchemas = false,
                UseLatestVersion = true
            };
            config.Set("rules.secret", "mysecret");
            RuleRegistry ruleRegistry = new RuleRegistry();
            IRuleExecutor ruleExecutor = new EncryptionExecutor(dekRegistryClient, clock);
            ruleRegistry.RegisterExecutor(ruleExecutor);
            var serializer = new JsonSerializer<Customer>(schemaRegistryClient, config, null,
                ruleRegistry);
            var deserializer = new JsonDeserializer<Customer>(schemaRegistryClient, null, null,
                ruleRegistry);

            var user = new Customer
            {
                FavoriteColor = "blue",
                FavoriteNumber = 100,
                Name = "awesome"
            };

            Headers headers = new Headers();
            var bytes = await serializer
                .SerializeAsync(user, new SerializationContext(MessageComponentType.Value, testTopic, headers));
            var result = await deserializer.DeserializeAsync(bytes, false,
                new SerializationContext(MessageComponentType.Value, testTopic, headers));

            // The user name has been modified
            Assert.Equal("awesome", result.Name);
            Assert.Equal(user.FavoriteColor, result.FavoriteColor);
            Assert.Equal(user.FavoriteNumber, result.FavoriteNumber);
        }

        [Fact]
        public async Task JSONataFullyCompatible()
        {
            var rule1To2 = "$merge([$sift($, function($v, $k) {$k != 'name'}), {'full_name': $.'name'}])";
            var rule2To1 = "$merge([$sift($, function($v, $k) {$k != 'full_name'}), {'name': $.'full_name'}])";
            var rule2To3 = "$merge([$sift($, function($v, $k) {$k != 'full_name'}), {'title': $.'full_name'}])";
            var rule3To2 = "$merge([$sift($, function($v, $k) {$k != 'title'}), {'full_name': $.'title'}])";

            var schemaStr = @"{
              ""type"": ""object"",
              ""properties"": {
                ""favorite_color"": {
                  ""type"": ""string""
                },
                ""favorite_number"": {
                  ""type"": ""number""
                },
                ""name"": {
                  ""type"": ""string""
                }
              }
            }";
            var schema = new RegisteredSchema("topic-value", 1, 1, schemaStr, SchemaType.Json, null);
            schema.Metadata = new Metadata(null, new Dictionary<string, string>
                {
                    { "application.version", "1" }

                }, new HashSet<string>()
            );
            store[schemaStr] = 1;
            var config1 = new JsonSerializerConfig
            {
                AutoRegisterSchemas = false,
                UseLatestVersion = false,
                UseLatestWithMetadata = new Dictionary<string, string> { { "application.version", "1" } }
            };
            var deserConfig1 = new JsonDeserializerConfig
            {
                UseLatestVersion = false,
                UseLatestWithMetadata = new Dictionary<string, string> { { "application.version", "1" } }
            };
            var serializer1 = new JsonSerializer<Customer>(schemaRegistryClient, config1);
            var deserializer1 = new JsonDeserializer<Customer>(schemaRegistryClient, deserConfig1);

            var user = new Customer
            {
                FavoriteColor = "blue",
                FavoriteNumber = 100,
                Name = "awesome"
            };

            var newSchemaStr = @"{
              ""type"": ""object"",
              ""properties"": {
                ""favorite_color"": {
                  ""type"": ""string""
                },
                ""favorite_number"": {
                  ""type"": ""number""
                },
                ""full_name"": {
                  ""type"": ""string""
                }
              }
            }";
            var newSchema = new RegisteredSchema("topic-value", 2, 2, newSchemaStr, SchemaType.Json, null);
            newSchema.Metadata = new Metadata(null, new Dictionary<string, string>
                {
                    { "application.version", "2" }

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
            var config2 = new JsonSerializerConfig
            {
                AutoRegisterSchemas = false,
                UseLatestVersion = false,
                UseLatestWithMetadata = new Dictionary<string, string> { { "application.version", "2" } }
            };
            var deserConfig2 = new JsonDeserializerConfig
            {
                UseLatestVersion = false,
                UseLatestWithMetadata = new Dictionary<string, string> { { "application.version", "2" } }
            };
            var serializer2 = new JsonSerializer<NewCustomer>(schemaRegistryClient, config2);
            var deserializer2 = new JsonDeserializer<NewCustomer>(schemaRegistryClient, deserConfig2);

            var newUser = new NewCustomer
            {
                FavoriteColor = "blue",
                FavoriteNumber = 100,
                FullName = "awesome"
            };

            var newerSchemaStr = @"{
              ""type"": ""object"",
              ""properties"": {
                ""favorite_color"": {
                  ""type"": ""string""
                },
                ""favorite_number"": {
                  ""type"": ""number""
                },
                ""title"": {
                  ""type"": ""string""
                }
              }
            }";
            var newerSchema = new RegisteredSchema("topic-value", 3, 3, newerSchemaStr, SchemaType.Json, null);
            newerSchema.Metadata = new Metadata(null, new Dictionary<string, string>
                {
                    { "application.version", "3" }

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
            var config3 = new JsonSerializerConfig
            {
                AutoRegisterSchemas = false,
                UseLatestVersion = false,
                UseLatestWithMetadata = new Dictionary<string, string> { { "application.version", "3" } }
            };
            var deserConfig3 = new JsonDeserializerConfig
            {
                UseLatestVersion = false,
                UseLatestWithMetadata = new Dictionary<string, string> { { "application.version", "3" } }
            };
            var serializer3 = new JsonSerializer<NewerCustomer>(schemaRegistryClient, config3);
            var deserializer3 = new JsonDeserializer<NewerCustomer>(schemaRegistryClient, deserConfig3);

            var newerUser = new NewerCustomer
            {
                FavoriteColor = "blue",
                FavoriteNumber = 100,
                Title = "awesome"
            };

            store[schemaStr] = 1;
            store[newSchemaStr] = 2;
            store[newerSchemaStr] = 3;
            subjectStore["topic-value"] = new List<RegisteredSchema> { schema, newSchema, newerSchema };

            Headers headers = new Headers();
            var bytes = await serializer1
                .SerializeAsync(user, new SerializationContext(MessageComponentType.Value, testTopic, headers));
            await DeserializeAllVersions(deserializer1, deserializer2, deserializer3, bytes, headers, user);

            bytes = await serializer2.SerializeAsync(newUser,
                new SerializationContext(MessageComponentType.Value, testTopic, headers));
            await DeserializeAllVersions(deserializer1, deserializer2, deserializer3, bytes, headers, user);

            bytes = await serializer3.SerializeAsync(newerUser,
                new SerializationContext(MessageComponentType.Value, testTopic, headers));
            await DeserializeAllVersions(deserializer1, deserializer2, deserializer3, bytes, headers, user);
        }

        private async Task DeserializeAllVersions(JsonDeserializer<Customer> deserializer1,
            JsonDeserializer<NewCustomer> deserializer2, JsonDeserializer<NewerCustomer> deserializer3,
            byte[] bytes, Headers headers, Customer user)
        {
            var result1 = await deserializer1.DeserializeAsync(bytes, false,
                new SerializationContext(MessageComponentType.Value, testTopic, headers));
            var result2 = await deserializer2.DeserializeAsync(bytes, false,
                new SerializationContext(MessageComponentType.Value, testTopic, headers));
            var result3 = await deserializer3.DeserializeAsync(bytes, false,
                new SerializationContext(MessageComponentType.Value, testTopic, headers));

            Assert.Equal("awesome", result1.Name);
            Assert.Equal(user.FavoriteColor, result1.FavoriteColor);
            Assert.Equal(user.FavoriteNumber, result1.FavoriteNumber);

            Assert.Equal("awesome", result2.FullName);
            Assert.Equal(user.FavoriteColor, result2.FavoriteColor);
            Assert.Equal(user.FavoriteNumber, result2.FavoriteNumber);

            Assert.Equal("awesome", result3.Title);
            Assert.Equal(user.FavoriteColor, result3.FavoriteColor);
            Assert.Equal(user.FavoriteNumber, result3.FavoriteNumber);
        }

        [Fact]
        public async Task AssociatedNameStrategy()
        {
            // Setup association for the topic
            var associatedSubject = "my-associated-json-subject-value";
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

            var serializerConfig = new JsonSerializerConfig
            {
                AutoRegisterSchemas = true,
                SubjectNameStrategy = SubjectNameStrategy.Associated
            };
            var serializer = new JsonSerializer<UInt32Value>(schemaRegistryClient, serializerConfig);
            var deserializerConfig = new JsonDeserializerConfig
            {
                SubjectNameStrategy = SubjectNameStrategy.Associated
            };
            var deserializer = new JsonDeserializer<UInt32Value>(schemaRegistryClient, deserializerConfig);

            var v = new UInt32Value { Value = 1234 };
            var bytes = await serializer.SerializeAsync(v, new SerializationContext(MessageComponentType.Value, testTopic));
            var result = await deserializer.DeserializeAsync(bytes, false, new SerializationContext(MessageComponentType.Value, testTopic));

            Assert.Equal(v.Value, result.Value);
        }

        [Fact]
        public async Task AssociatedNameStrategyWithFallback()
        {
            // No association is set up, so it should fall back to TopicNameStrategy
            var serializerConfig = new JsonSerializerConfig
            {
                AutoRegisterSchemas = true,
                SubjectNameStrategy = SubjectNameStrategy.Associated
            };
            var serializer = new JsonSerializer<UInt32Value>(schemaRegistryClient, serializerConfig);
            var deserializerConfig = new JsonDeserializerConfig
            {
                SubjectNameStrategy = SubjectNameStrategy.Associated
            };
            var deserializer = new JsonDeserializer<UInt32Value>(schemaRegistryClient, deserializerConfig);

            var v = new UInt32Value { Value = 42 };
            var bytes = await serializer.SerializeAsync(v, new SerializationContext(MessageComponentType.Value, testTopic));
            var result = await deserializer.DeserializeAsync(bytes, false, new SerializationContext(MessageComponentType.Value, testTopic));

            Assert.Equal(v.Value, result.Value);
        }

        [Fact]
        public async Task AssociatedNameStrategyWithKafkaClusterId()
        {
            // Setup association for the topic with a specific kafka cluster ID as namespace
            var kafkaClusterId = "lkc-12345";
            var associatedSubject = "cluster-specific-json-subject-value";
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

            var serializerConfig = new JsonSerializerConfig
            {
                AutoRegisterSchemas = true,
                SubjectNameStrategy = SubjectNameStrategy.Associated
            };
            serializerConfig.Set(Confluent.SchemaRegistry.AssociatedNameStrategy.KafkaClusterIdConfig, kafkaClusterId);
            var serializer = new JsonSerializer<UInt32Value>(schemaRegistryClient, serializerConfig);

            var deserializerConfig = new JsonDeserializerConfig
            {
                SubjectNameStrategy = SubjectNameStrategy.Associated
            };
            deserializerConfig.Set(Confluent.SchemaRegistry.AssociatedNameStrategy.KafkaClusterIdConfig, kafkaClusterId);
            var deserializer = new JsonDeserializer<UInt32Value>(schemaRegistryClient, deserializerConfig);

            var v = new UInt32Value { Value = 777 };
            var bytes = await serializer.SerializeAsync(v, new SerializationContext(MessageComponentType.Value, testTopic));
            var result = await deserializer.DeserializeAsync(bytes, false, new SerializationContext(MessageComponentType.Value, testTopic));

            Assert.Equal(v.Value, result.Value);
        }

        [Fact]
        public async Task ValidateBeforeDomainRulesWithValidData()
        {
            var schemaStr = @"{
              ""type"": ""object"",
              ""properties"": {
                ""favorite_color"": {
                  ""type"": ""string""
                },
                ""favorite_number"": {
                  ""type"": ""number""
                },
                ""name"": {
                  ""type"": ""string""
                }
              }
            }";
            var schema = new RegisteredSchema("topic-value", 1, 1, schemaStr, SchemaType.Json, null);
            store[schemaStr] = 1;
            subjectStore["topic-value"] = new List<RegisteredSchema> { schema };
            var config = new JsonSerializerConfig
            {
                AutoRegisterSchemas = false,
                UseLatestVersion = true,
                ValidateBeforeDomainRules = true
            };
            var serializer = new JsonSerializer<Customer>(schemaRegistryClient, config);
            var deserializerConfig = new JsonDeserializerConfig
            {
                ValidateBeforeDomainRules = true
            };
            var deserializer = new JsonDeserializer<Customer>(schemaRegistryClient, deserializerConfig);

            var user = new Customer
            {
                FavoriteColor = "blue",
                FavoriteNumber = 100,
                Name = "awesome"
            };

            var bytes = await serializer.SerializeAsync(user, new SerializationContext(MessageComponentType.Value, testTopic));
            Assert.NotNull(bytes);
            var result = await deserializer.DeserializeAsync(bytes, false, new SerializationContext(MessageComponentType.Value, testTopic));
            Assert.Equal(user.Name, result.Name);
            Assert.Equal(user.FavoriteColor, result.FavoriteColor);
            Assert.Equal(user.FavoriteNumber, result.FavoriteNumber);
        }

        [Fact]
        public async Task ValidateBeforeDomainRulesWithInvalidData()
        {
            // Schema expects favorite_number to be a string, but Customer has it as int
            var schemaStr = @"{
              ""type"": ""object"",
              ""properties"": {
                ""favorite_color"": {
                  ""type"": ""string""
                },
                ""favorite_number"": {
                  ""type"": ""string""
                },
                ""name"": {
                  ""type"": ""string""
                }
              }
            }";
            var schema = new RegisteredSchema("topic-value", 1, 1, schemaStr, SchemaType.Json, null);
            store[schemaStr] = 1;
            subjectStore["topic-value"] = new List<RegisteredSchema> { schema };
            var config = new JsonSerializerConfig
            {
                AutoRegisterSchemas = false,
                UseLatestVersion = true,
                ValidateBeforeDomainRules = true
            };
            var serializer = new JsonSerializer<Customer>(schemaRegistryClient, config);

            var user = new Customer
            {
                FavoriteColor = "blue",
                FavoriteNumber = 100,
                Name = "awesome"
            };

            try
            {
                await serializer.SerializeAsync(user, new SerializationContext(MessageComponentType.Value, testTopic));
                Assert.Fail("Serialization did not throw an expected exception");
            }
            catch (InvalidDataException ex)
            {
                Assert.Equal("Schema validation failed for properties: [#/favorite_number]", ex.Message);
            }
            catch (Exception ex)
            {
                Assert.Fail(
                    $"Serialization threw exception of type {ex.GetType().FullName} instead of the expected {typeof(InvalidDataException).FullName}");
            }
        }

        [Fact]
        public async Task MultiTopicReuseEncodesCorrectSchemaIdPerSubject()
        {
            var mockClient = new Moq.Mock<ISchemaRegistryClient>();
            mockClient.Setup(x => x.RegisterSchemaWithResponseAsync("topic-a-value", Moq.It.IsAny<Schema>(), Moq.It.IsAny<bool>()))
                .Returns((string s, Schema sc, bool _) => Task.FromResult(new RegisteredSchema(s, 1, 101, sc.SchemaString, sc.SchemaType, sc.References)));
            mockClient.Setup(x => x.RegisterSchemaWithResponseAsync("topic-b-value", Moq.It.IsAny<Schema>(), Moq.It.IsAny<bool>()))
                .Returns((string s, Schema sc, bool _) => Task.FromResult(new RegisteredSchema(s, 1, 202, sc.SchemaString, sc.SchemaType, sc.References)));

            var serializer = new JsonSerializer<Customer>(mockClient.Object, new JsonSerializerConfig { SubjectNameStrategy = SubjectNameStrategy.Topic });
            var customer = new Customer { Name = "alice", FavoriteColor = "blue", FavoriteNumber = 1 };

            var bytesA1 = await serializer.SerializeAsync(customer, new SerializationContext(MessageComponentType.Value, "topic-a"));
            var bytesB1 = await serializer.SerializeAsync(customer, new SerializationContext(MessageComponentType.Value, "topic-b"));
            var bytesA2 = await serializer.SerializeAsync(customer, new SerializationContext(MessageComponentType.Value, "topic-a"));

            Assert.Equal(101, System.Net.IPAddress.NetworkToHostOrder(BitConverter.ToInt32(bytesA1, 1)));
            Assert.Equal(202, System.Net.IPAddress.NetworkToHostOrder(BitConverter.ToInt32(bytesB1, 1)));
            Assert.Equal(101, System.Net.IPAddress.NetworkToHostOrder(BitConverter.ToInt32(bytesA2, 1)));
        }
    }

    class Customer
    {
        [JsonProperty("favorite_color")]
        public string FavoriteColor { get; set; }
        [JsonProperty("favorite_number")]
        public int FavoriteNumber { get; set; }
        [JsonProperty("name")]
        public string Name { get; set; }
    }
    
    class NewCustomer
    {
        [JsonProperty("favorite_color")]
        public string FavoriteColor { get; set; }
        [JsonProperty("favorite_number")]
        public int FavoriteNumber { get; set; }
        [JsonProperty("full_name")]
        public string FullName { get; set; }
    }
    
    class NewerCustomer
    {
        [JsonProperty("favorite_color")]
        public string FavoriteColor { get; set; }
        [JsonProperty("favorite_number")]
        public int FavoriteNumber { get; set; }
        [JsonProperty("title")]
        public string Title { get; set; }
    }

    class JsonPerson
    {
        public string Name { get; set; }
        public Address Address { get; set; }
    }

    class JsonPersonWithList
    {
        public string Name { get; set; }
        public List<Address> Addresses { get; set; }
    }

    class Address
    {
        public int DoorNumber { get; set; }
        public string DoorPin { get; set; }
    }

    class PinsHolder
    {
        [JsonProperty("pins")]
        public Pins Pins { get; set; }
    }

    class Pins
    {
        [JsonProperty("pin")]
        public string Pin { get; set; }
        [JsonProperty("npin")]
        public string Npin { get; set; }
    }

    class Message
    {
        [JsonProperty("messageType")]
        public string MessageType { get; set; }
        [JsonProperty("version")]
        public string Version { get; set; }
        [JsonProperty("payload")]
        public Payload Payload { get; set; }
    }

    class Payload
    {
        [JsonProperty("messageId")]
        public string MessageId { get; set; }
        [JsonProperty("timestamp")]
        public int Timestamp { get; set; }
    }

}
