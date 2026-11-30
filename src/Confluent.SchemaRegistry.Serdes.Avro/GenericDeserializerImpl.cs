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

using System;
using System.Collections.Generic;
using System.IO;
using System.Text;
using System.Threading.Tasks;
using Avro;
using Avro.IO;
using Avro.Generic;
using Confluent.Kafka;
using Newtonsoft.Json;
using Newtonsoft.Json.Linq;


namespace Confluent.SchemaRegistry.Serdes
{
    internal class GenericDeserializerImpl : AsyncDeserializer<GenericRecord, Avro.Schema>
    {
        /// <remarks>
        ///     A datum reader cache (one corresponding to each write schema that's been seen)
        ///     is maintained so that they only need to be constructed once.
        /// </remarks>
        private readonly Dictionary<(Avro.Schema, Avro.Schema), DatumReader<GenericRecord>> datumReaderBySchema 
            = new Dictionary<(Avro.Schema, Avro.Schema), DatumReader<GenericRecord>>();
       
        public GenericDeserializerImpl(
            ISchemaRegistryClient schemaRegistryClient, 
            AvroDeserializerConfig config,
            RuleRegistry ruleRegistry) : base(schemaRegistryClient, config, ruleRegistry)
        {
            this.subjectNameStrategy = (config?.SubjectNameStrategy ?? SubjectNameStrategy.Associated).ToAsyncDelegate(schemaRegistryClient, config, out this.associatedNameStrategy);

            if (config == null) { return; }

            if (config.UseLatestVersion != null) { this.useLatestVersion = config.UseLatestVersion.Value; }
            if (config.UseLatestWithMetadata != null) { this.useLatestWithMetadata = config.UseLatestWithMetadata; }
            if (config.SchemaIdStrategy != null) { this.schemaIdDecoder = config.SchemaIdStrategy.Value.ToDeserializer(); }
        }

        public override async Task<GenericRecord> DeserializeAsync(ReadOnlyMemory<byte> data, bool isNull,
            SerializationContext context)
        {
            return isNull
                ? default
                : await Deserialize(context.Topic, context.Headers, data,
                    context.Component == MessageComponentType.Key).ConfigureAwait(false);
        }

        private async Task<GenericRecord> Deserialize(string topic, Headers headers, ReadOnlyMemory<byte> array, bool isKey)
        {
            try
            {
                // Note: topic is not necessary for deserialization (or knowing if it's a key 
                // or value) only the schema id is needed.

                string subject = await GetSubjectName(topic, isKey, null).ConfigureAwait(false);
                RegisteredSchema latestSchema = null;
                if (subject != null)
                {
                    latestSchema = await GetReaderSchema(subject)
                        .ConfigureAwait(continueOnCapturedContext: false);
                }

                Schema writerSchemaJson;
                Avro.Schema writerSchema;
                Schema readerSchemaJson;
                Avro.Schema readerSchema;
                GenericRecord data;
                IList<Migration> migrations = new List<Migration>();
                SerializationContext context = new SerializationContext(
                    isKey ? MessageComponentType.Key : MessageComponentType.Value, topic, headers);
                SchemaId writerId = new SchemaId(SchemaType.Avro);
                var payload = schemaIdDecoder.Decode(array, context, ref writerId);
                
                (writerSchemaJson, writerSchema) = await GetWriterSchema(subject, writerId).ConfigureAwait(false);
                if (subject == null)
                {
                    subject = await GetSubjectName(topic, isKey, writerSchema.Fullname).ConfigureAwait(false);
                    if (subject != null)
                    {
                        latestSchema = await GetReaderSchema(subject)
                            .ConfigureAwait(continueOnCapturedContext: false);
                    }
                }
                var ruleResult = await ExecuteRules(isKey, subject, topic, headers, RulePhase.Encoding, RuleMode.Read,
                        null, writerSchemaJson, payload, null)
                    .ConfigureAwait(continueOnCapturedContext: false);
                payload = ruleResult is byte[] bytes ? new ReadOnlyMemory<byte>(bytes) : (ReadOnlyMemory<byte>)ruleResult;

                if (latestSchema != null)
                {
                    migrations = await GetMigrations(subject, writerSchemaJson, latestSchema)
                        .ConfigureAwait(continueOnCapturedContext: false);
                }

                // With read rules to run, an encrypted variant decodes unchecked for them to
                // decrypt; whatever is still unchecked after them is validated below.
                bool readRules = HasDomainRules(latestSchema ?? writerSchemaJson);
                bool keptUnchecked = false;
                DatumReader<GenericRecord> datumReader;
                if (migrations.Count > 0)
                {
                    using (var stream = new ReadOnlyMemoryStream(payload))
                    {
                        var reader = new GenericReader<GenericRecord>(writerSchema, writerSchema);
                        data = Decode(() => reader.Read(default(GenericRecord), new BinaryDecoder(stream)),
                            readRules, ref keptUnchecked);
                    }

                    string jsonString;
                    using (var jsonStream = new MemoryStream())
                    {
                        GenericRecord record = data;
                        DatumWriter<object> datumWriter = new GenericDatumWriter<object>(writerSchema);

                        JsonEncoder encoder = new JsonEncoder(writerSchema, jsonStream);
                        datumWriter.Write(record, encoder);
                        encoder.Flush();

                        jsonString = Encoding.UTF8.GetString(jsonStream.ToArray());
                    }

                    JToken json = JToken.Parse(jsonString);
                    json = (JToken)await ExecuteMigrations(migrations, isKey, subject, topic, headers, json)
                        .ConfigureAwait(continueOnCapturedContext: false);
                    readerSchemaJson = latestSchema;
                    readerSchema = await GetParsedSchema(readerSchemaJson).ConfigureAwait(false);
                    Avro.IO.Decoder decoder = new JsonDecoder(readerSchema, json.ToString(Formatting.None));

                    datumReader = new GenericReader<GenericRecord>(readerSchema, readerSchema);
                    data = Decode(() => datumReader.Read(default(GenericRecord), decoder),
                        readRules, ref keptUnchecked);
                }
                else
                {
                    if (latestSchema != null)
                    {
                        readerSchemaJson = latestSchema;
                        readerSchema = await GetParsedSchema(readerSchemaJson).ConfigureAwait(false);
                    }
                    else
                    {
                        readerSchemaJson = writerSchemaJson;
                        readerSchema = writerSchema;
                    }
                    datumReader = await GetDatumReader(writerSchema, readerSchema).ConfigureAwait(false);

                    using (var stream = new ReadOnlyMemoryStream(payload))
                    {
                        data = Decode(() => datumReader.Read(default(GenericRecord), new BinaryDecoder(stream)),
                            readRules, ref keptUnchecked);
                    }
                }

                FieldTransformer fieldTransformer = async (ctx, transform, message) => 
                {
                    return await AvroUtils.Transform(ctx, readerSchema, message, transform).ConfigureAwait(false);
                };
                data = (GenericRecord)await ExecuteRules(isKey, subject, topic, headers, RuleMode.Read,
                        null, readerSchemaJson, data, fieldTransformer)
                    .ConfigureAwait(continueOnCapturedContext: false);

                if (keptUnchecked)
                {
                    // A variant no rule decrypted fails here, as it would have in the decode.
                    data = (GenericRecord)AvroUtils.CheckVariants(data);
                }

                return data;
            }
            catch (AggregateException e)
            {
                throw e.InnerException;
            }
        }

        private static bool HasDomainRules(Schema schema) =>
            schema?.RuleSet?.DomainRules != null && schema.RuleSet.DomainRules.Count > 0;

        /// <summary>
        ///     Runs a synchronous decode, keeping an invalid variant unchecked when read rules are
        ///     to run. The scope is per thread, so it must not span an await.
        /// </summary>
        private static GenericRecord Decode(Func<GenericRecord> read, bool readRules, ref bool keptUnchecked)
        {
            if (!readRules)
            {
                return read();
            }

            using (var scope = new UncheckedVariantScope())
            {
                GenericRecord data = read();
                keptUnchecked |= scope.Kept;
                return data;
            }
        }

        protected override async Task<Avro.Schema> ParseSchema(Schema schema)
        {
            SchemaNames namedSchemas = await AvroUtils.ResolveNamedSchema(schema, schemaRegistryClient)
                .ConfigureAwait(continueOnCapturedContext: false);
            // A by-name reference to confluent.type.Variant loses the variant logical type in
            // Apache.Avro; rebinding the reference before the parse restores it. See
            // VariantSchemaRebinder. A no-op for every schema without one.
            return Avro.Schema.Parse(
                VariantSchemaRebinder.Rebind(schema.SchemaString), namedSchemas);
        }

        private async Task<DatumReader<GenericRecord>> GetDatumReader(Avro.Schema writerSchema, Avro.Schema readerSchema)
        {
            DatumReader<GenericRecord> datumReader;
            await serdeMutex.WaitAsync().ConfigureAwait(continueOnCapturedContext: false);
            try
            {
                if (datumReaderBySchema.TryGetValue((writerSchema, readerSchema), out datumReader))
                {
                    return datumReader;

                }
                else
                {
                    if (datumReaderBySchema.Count > schemaRegistryClient.MaxCachedSchemas)
                    {
                        datumReaderBySchema.Clear();
                    }

                    if (readerSchema == null)
                    {
                        readerSchema = writerSchema;
                    }
                    datumReader = new GenericReader<GenericRecord>(writerSchema, readerSchema);
                    datumReaderBySchema[(writerSchema, readerSchema)] = datumReader;
                    return datumReader;
                }
            }
            finally
            {
                serdeMutex.Release();
            }
        }
    }
}
