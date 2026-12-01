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
using System.Threading;
using Avro;
using Avro.Generic;
using Avro.Util;

namespace Confluent.SchemaRegistry.Serdes
{
    /// <summary>
    ///     The Avro <c>variant</c> logical type: a record of two <c>bytes</c> fields
    ///     (<c>metadata</c>, <c>value</c>) carrying a Spark/Parquet Variant. A field with this
    ///     logical type decodes to / encodes from a <see cref="Variant" />, so serde consumers and
    ///     CEL rules see a first-class Variant. The Avro serializer and deserializer register it
    ///     automatically via <see cref="EnsureRegistered" />. This is the .NET counterpart of
    ///     Java's <c>io.confluent.avro.type.VariantConversion</c>.
    /// </summary>
    public class VariantLogicalType : LogicalType
    {
        /// <summary>
        ///     The Avro logical type name, <c>"variant"</c>.
        /// </summary>
        public const string LogicalTypeName = "variant";

        /// <summary>
        ///     Runs the registration once. <see cref="LazyThreadSafetyMode.ExecutionAndPublication" />
        ///     is the point: a competing caller blocks until registration has completed rather
        ///     than proceeding as soon as the attempt has started. An <c>Interlocked</c> flag set
        ///     up front let a second thread parse a variant schema while the first was still
        ///     inside <c>Register</c>, so the logical type was not yet there to be found. This is
        ///     what the reference gets from a JVM static initializer, which runs exactly once and
        ///     blocks other threads until it returns (AvroSchemaUtils' static block).
        /// </summary>
        private static readonly Lazy<bool> registration = new Lazy<bool>(
            () =>
            {
                // Only if the name is free, matching the reference's
                // AvroSchemaUtils.registerLogicalTypeIfAbsent. Apache.Avro's Register
                // "registers or replaces" a process-wide slot keyed by logical type name, and
                // another library may legitimately own "variant" - Apache Iceberg registers the
                // same name, unconditionally. Leaving ours conditional means whichever library
                // claimed it first keeps it, rather than construction of a serializer silently
                // replacing someone else's implementation.
                if (!IsVariantRegistered())
                {
                    LogicalTypeFactory.Instance.Register(new VariantLogicalType());
                }

                return true;
            },
            LazyThreadSafetyMode.ExecutionAndPublication);

        /// <summary>
        ///     Whether something already owns the <c>variant</c> logical type name.
        ///
        ///     <para>
        ///         A logical type parses to a <see cref="LogicalSchema" /> whether or not its name
        ///         is registered - registration only supplies the implementation - so a probe
        ///         schema can be handed to the factory and the answer read off what comes back:
        ///         an <c>UnknownLogicalType</c> means the name is free.
        ///     </para>
        /// </summary>
        private static bool IsVariantRegistered()
        {
            var probe = (LogicalSchema)Avro.Schema.Parse(
                @"{""type"":""record"",""name"":""confluent.type.Variant"","
                + @"""logicalType"":""" + LogicalTypeName + @""",""fields"":["
                + @"{""name"":""metadata"",""type"":""bytes""},"
                + @"{""name"":""value"",""type"":""bytes""}]}");
            return !(LogicalTypeFactory.Instance.GetFromLogicalSchema(probe, true)
                is UnknownLogicalType);
        }

        /// <summary>
        ///     Registers the variant logical type with the process-wide
        ///     <see cref="LogicalTypeFactory" /> exactly once. Called from the Avro serializer and
        ///     deserializer constructors so a <c>confluent.type.Variant</c> record surfaces as a
        ///     <see cref="Variant" /> without any explicit setup by the caller.
        /// </summary>
        public static void EnsureRegistered()
        {
            _ = registration.Value;
        }

        /// <summary>
        ///     Initializes a new instance of the <see cref="VariantLogicalType" /> class.
        /// </summary>
        public VariantLogicalType() : base(LogicalTypeName)
        {
        }

        /// <summary>
        ///     Converts a <see cref="Variant" /> to its base Avro record (two <c>bytes</c> fields).
        /// </summary>
        public override object ConvertToBaseValue(object logicalValue, LogicalSchema schema)
        {
            // An encrypted variant comes from the field rule as unchecked bytes.
            if (logicalValue is VariantBytes raw)
            {
                return ToBaseRecord(raw, (RecordSchema)schema.BaseSchema);
            }

            var variant = (Variant)logicalValue;
            var record = new GenericRecord((RecordSchema)schema.BaseSchema);
            record.Add("metadata", variant.MetadataBytes);
            record.Add("value", variant.StandaloneValueBytes);
            return record;
        }

        /// <summary>
        ///     Converts a base Avro record (two <c>bytes</c> fields) to a <see cref="Variant" />.
        /// </summary>
        public override object ConvertToLogicalValue(object baseValue, LogicalSchema schema)
        {
            var record = (GenericRecord)baseValue;
            var metadata = (byte[])record["metadata"];
            var value = (byte[])record["value"];
            // No metadata bytes means an absent variant, which the reference reports as null
            // (VariantUtils.toVariant: "the Variant, or null when there are no metadata bytes").
            // Constructing one here would index metadata[0] and throw before the CEL layer could
            // ever see the absence.
            if (metadata == null || metadata.Length == 0)
            {
                return null;
            }

            if (UncheckedVariantScope.Current == null)
            {
                return new Variant(value, metadata);
            }

            // A read rule may yet decrypt bytes that are not a variant; the scope's owner
            // validates whatever is still unchecked once its rules have run.
            try
            {
                return new Variant(value, metadata);
            }
            catch (VariantException)
            {
                UncheckedVariantScope.Current.Kept = true;
                return new VariantBytes(metadata, value);
            }
        }

        /// <summary>
        ///     Returns the CLR type a variant field surfaces as, <see cref="Variant" />.
        /// </summary>
        public override Type GetCSharpType(bool nullable) => typeof(Variant);

        /// <summary>
        ///     Builds the base Avro record for a <see cref="Variant" /> against a plain
        ///     <see cref="RecordSchema" />.
        ///
        ///     <para>
        ///         <see cref="ConvertToBaseValue" /> needs a <see cref="LogicalSchema" />, which is
        ///         precisely what a by-name reference site does not have. This is the
        ///         same two lines against the record schema directly, so the reference site and the
        ///         definition site encode identically rather than through two conversions that
        ///         could drift.
        ///     </para>
        /// </summary>
        internal static GenericRecord ToBaseRecord(Variant variant, RecordSchema schema)
        {
            var record = new GenericRecord(schema);
            record.Add("metadata", variant.MetadataBytes);
            record.Add("value", variant.StandaloneValueBytes);
            return record;
        }

        /// <summary>The base Avro record for unchecked variant bytes.</summary>
        internal static GenericRecord ToBaseRecord(VariantBytes raw, RecordSchema schema)
        {
            var record = new GenericRecord(schema);
            record.Add("metadata", raw.Metadata);
            record.Add("value", raw.Value);
            return record;
        }

        /// <summary>
        ///     Returns whether <paramref name="logicalValue" /> is a <see cref="Variant" />, or the
        ///     unchecked <see cref="VariantBytes" /> of an encrypted one.
        /// </summary>
        public override bool IsInstanceOfLogicalType(object logicalValue) =>
            logicalValue is Variant || logicalValue is VariantBytes;

        /// <summary>
        ///     Validates that the base schema is a record with exactly the two <c>bytes</c> fields
        ///     <c>metadata</c> and <c>value</c>.
        /// </summary>
        /// <remarks>
        ///     The field names and types are checked, not just the field count, because
        ///     <see cref="ConvertToBaseValue" /> and <see cref="ConvertToLogicalValue" /> index the
        ///     record by those names and cast both to <c>byte[]</c>. Without the full check a
        ///     two-field record of any shape passed validation and then failed later with a
        ///     KeyNotFoundException or an InvalidCastException. Matches the Java reference, whose
        ///     VariantLogicalType.isVariantSchema applies exactly these conditions.
        /// </remarks>
        public override void ValidateSchema(LogicalSchema schema)
        {
            if (!(schema.BaseSchema is RecordSchema record)
                || record.Fields.Count != 2
                || !record.TryGetField("metadata", out Field metadataField)
                || metadataField.Schema.Tag != Avro.Schema.Type.Bytes
                || !record.TryGetField("value", out Field valueField)
                || valueField.Schema.Tag != Avro.Schema.Type.Bytes)
            {
                throw new AvroTypeException(
                    "variant logical type requires a record with 'metadata' and 'value' bytes fields");
            }
        }
    }

    /// <summary>
    ///     While open on this thread, a decoded variant whose bytes are not a valid variant (an
    ///     encrypted one) is kept as <see cref="VariantBytes" /> for a read rule to decrypt,
    ///     instead of failing the decode. Its owner must validate what is left afterwards.
    /// </summary>
    internal sealed class UncheckedVariantScope : IDisposable
    {
        [ThreadStatic]
        private static UncheckedVariantScope current;

        private readonly UncheckedVariantScope previous;

        internal static UncheckedVariantScope Current => current;

        /// <summary>Whether any variant was kept unchecked.</summary>
        internal bool Kept { get; set; }

        internal UncheckedVariantScope()
        {
            previous = current;
            current = this;
        }

        public void Dispose()
        {
            current = previous;
        }
    }
}
