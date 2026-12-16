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

using System.Collections.Generic;
using System.Threading.Tasks;
using Google.Protobuf;
using Google.Protobuf.Reflection;

namespace Confluent.SchemaRegistry.Encryption
{
    public class FieldEncryptionExecutor : FieldRuleExecutor
    {
        public static void Register()
        {
            RuleRegistry.RegisterRuleExecutor(new FieldEncryptionExecutor());
        }

        public static readonly string RuleType = "ENCRYPT";

        public static readonly string EncryptKekName = EncryptionExecutor.EncryptKekName;
        public static readonly string EncryptKmsKeyid = EncryptionExecutor.EncryptKmsKeyid;
        public static readonly string EncryptKmsType = EncryptionExecutor.EncryptKmsType;
        public static readonly string EncryptDekAlgorithm = EncryptionExecutor.EncryptDekAlgorithm;
        public static readonly string EncryptDekExpiryDays = EncryptionExecutor.EncryptDekExpiryDays;

        public static readonly string KmsTypeSuffix = EncryptionExecutor.KmsTypeSuffix;

        internal EncryptionExecutor EncryptionExecutor;

        public FieldEncryptionExecutor()
        {
            EncryptionExecutor = new EncryptionExecutor();
        }

        public FieldEncryptionExecutor(IDekRegistryClient client, IClock clock)
        {
            EncryptionExecutor = new EncryptionExecutor(client, clock);
        }

        public override void Configure(IEnumerable<KeyValuePair<string, string>> config,
            ISchemaRegistryClient client = null)
        {
            EncryptionExecutor.Configure(config, client);
        }

        public override string Type() => RuleType;

        public override IFieldTransform NewTransform(RuleContext ctx)
        {
            FieldEncryptionExecutorTransform transform = new FieldEncryptionExecutorTransform(EncryptionExecutor);
            transform.Init(ctx);
            return transform;
        }

        public override void Dispose()
        {
            EncryptionExecutor.Dispose();
        }
    }

    public class FieldEncryptionExecutorTransform : IFieldTransform
    {

        private EncryptionExecutor encryptionExecutor;
        private EncryptionExecutorTransform transform;

        public FieldEncryptionExecutorTransform(EncryptionExecutor encryptionExecutor)
        {
            this.encryptionExecutor = encryptionExecutor;
        }
        
        public void Init(RuleContext ctx)
        {
            transform = encryptionExecutor.NewTransform(ctx);

        }

        private const string VariantTypeName = "confluent.type.Variant";
        private static readonly string[] VariantFieldNames = { "metadata", "value" };

        public async Task<object> Transform(RuleContext ctx, RuleContext.FieldContext fieldCtx, object fieldValue)
        {
            if (fieldValue is IMessage message && message.Descriptor.FullName == VariantTypeName)
            {
                return await TransformVariant(ctx, message).ConfigureAwait(false);
            }
            if (fieldValue is Variant || fieldValue is VariantBytes)
            {
                return await TransformAvroVariant(ctx, fieldValue).ConfigureAwait(false);
            }
            return await transform.Transform(ctx, fieldCtx.Type, fieldValue).ConfigureAwait(false);
        }

        // The Protobuf walk hands a variant over as one message. Its metadata and value are
        // encrypted (or decrypted) separately as bytes, as an ordinary bytes field would be.
        private async Task<IMessage> TransformVariant(RuleContext ctx, IMessage variant)
        {
            IMessage copy = variant.Descriptor.Parser.ParseFrom(variant.ToByteString());
            foreach (string name in VariantFieldNames)
            {
                FieldDescriptor fd = copy.Descriptor.FindFieldByName(name);
                byte[] bytes = ((ByteString)fd.Accessor.GetValue(copy)).ToByteArray();
                byte[] result = (byte[])await transform.Transform(ctx, RuleContext.Type.Bytes, bytes)
                    .ConfigureAwait(false);
                fd.Accessor.SetValue(copy, ByteString.CopyFrom(result));
            }
            return copy;
        }

        // The Avro walk hands a variant over as one value, metadata and value encrypted separately
        // as bytes. Written, the ciphertext travels as unchecked VariantBytes; read, the decrypted
        // bytes become a Variant, or stay VariantBytes if another rule's layer is still on them.
        private async Task<object> TransformAvroVariant(RuleContext ctx, object fieldValue)
        {
            byte[] metadata;
            byte[] value;
            if (fieldValue is Variant variant)
            {
                // Read, a Variant here holds ciphertext that happened to pass its check, so its
                // bytes are taken whole rather than parsed.
                metadata = variant.MetadataBytes;
                value = ctx.RuleMode == RuleMode.Write ? variant.StandaloneValueBytes : variant.ValueBytes;
            }
            else
            {
                var raw = (VariantBytes)fieldValue;
                metadata = raw.Metadata;
                value = raw.Value;
            }

            metadata = (byte[])await transform.Transform(ctx, RuleContext.Type.Bytes, metadata)
                .ConfigureAwait(false);
            value = (byte[])await transform.Transform(ctx, RuleContext.Type.Bytes, value)
                .ConfigureAwait(false);
            if (ctx.RuleMode != RuleMode.Read)
            {
                return new VariantBytes(metadata, value);
            }

            // Bytes that do not check are left for the deserializer, which validates whatever is
            // still unchecked after all its read rules
            try
            {
                return new Variant(value, metadata);
            }
            catch (VariantException)
            {
                return new VariantBytes(metadata, value);
            }
        }

        public void Dispose()
        {
            transform?.Dispose();
        }
    }
}