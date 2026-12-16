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

namespace Confluent.SchemaRegistry
{
    /// <summary>
    ///     The metadata and value bytes of a variant, unchecked. It carries a variant whose bytes
    ///     are not a valid <see cref="Variant" />, such as an encrypted one, between a field rule
    ///     and the serde; <see cref="ToVariant" /> validates them.
    /// </summary>
    public sealed class VariantBytes
    {
        /// <summary>Wraps the given metadata and value bytes without checking them.</summary>
        public VariantBytes(byte[] metadata, byte[] value)
        {
            Metadata = metadata ?? throw new ArgumentNullException(nameof(metadata));
            Value = value ?? throw new ArgumentNullException(nameof(value));
        }

        /// <summary>The metadata bytes.</summary>
        public byte[] Metadata { get; }

        /// <summary>The value bytes.</summary>
        public byte[] Value { get; }

        /// <summary>The variant these bytes encode, validated as any variant is.</summary>
        public Variant ToVariant() => new Variant(Value, Metadata);
    }
}
