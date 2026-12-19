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

using System.Collections.Generic;
using System.Runtime.CompilerServices;


namespace Confluent.SchemaRegistry.Serdes
{
    /// <summary>
    ///     Compares (writer schema, reader schema) cache keys by reference.
    /// </summary>
    /// <remarks>
    ///     Avro.Schema.GetHashCode is not memoized and walks the whole schema,
    ///     which is too costly to do for every message. Parsed schemas are
    ///     cached, so the same instances are passed in for the same schemas.
    /// </remarks>
    internal sealed class SchemaPairReferenceComparer : IEqualityComparer<(Avro.Schema, Avro.Schema)>
    {
        public static readonly SchemaPairReferenceComparer Instance = new SchemaPairReferenceComparer();

        public bool Equals((Avro.Schema, Avro.Schema) x, (Avro.Schema, Avro.Schema) y)
            => ReferenceEquals(x.Item1, y.Item1) && ReferenceEquals(x.Item2, y.Item2);

        public int GetHashCode((Avro.Schema, Avro.Schema) pair)
            => unchecked(RuntimeHelpers.GetHashCode(pair.Item1) * 397) ^ RuntimeHelpers.GetHashCode(pair.Item2);
    }
}
