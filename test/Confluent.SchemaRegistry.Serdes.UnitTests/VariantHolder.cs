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

namespace Confluent.Kafka.Examples.AvroSpecific
{
    using global::Avro;
    using global::Avro.Specific;
    using Confluent.SchemaRegistry.Serdes;
    using Variant = Confluent.SchemaRegistry.Variant;

    /// <summary>
    ///     A specific record with a variant field, written as avrogen would emit it.
    /// </summary>
    public partial class VariantHolder : ISpecificRecord
    {
        public static Schema _SCHEMA = ParseSchema();

        // The variant logical type has to be registered before the schema is parsed.
        private static Schema ParseSchema()
        {
            VariantLogicalType.EnsureRegistered();
            return Schema.Parse("{\"type\":\"record\",\"name\":\"VariantHolder\",\"namespace\":" +
                "\"Confluent.Kafka.Examples.AvroSpecific\",\"fields\":[{\"name\":\"name\",\"type\":\"string\"}," +
                "{\"name\":\"data\",\"type\":{\"type\":\"record\",\"name\":\"Variant\",\"namespace\":" +
                "\"confluent.type\",\"logicalType\":\"variant\",\"fields\":[{\"name\":\"metadata\"," +
                "\"type\":\"bytes\"},{\"name\":\"value\",\"type\":\"bytes\"}]}}]}");
        }

        private string _name;
        private Variant _data;

        public virtual Schema Schema
        {
            get
            {
                return VariantHolder._SCHEMA;
            }
        }

        public string name
        {
            get
            {
                return this._name;
            }
            set
            {
                this._name = value;
            }
        }

        public Variant data
        {
            get
            {
                return this._data;
            }
            set
            {
                this._data = value;
            }
        }

        public virtual object Get(int fieldPos)
        {
            switch (fieldPos)
            {
                case 0: return this.name;
                case 1: return this.data;
                default: throw new AvroRuntimeException("Bad index " + fieldPos + " in Get()");
            };
        }

        public virtual void Put(int fieldPos, object fieldValue)
        {
            switch (fieldPos)
            {
                case 0: this.name = (System.String)fieldValue; break;
                case 1: this.data = (Variant)fieldValue; break;
                default: throw new AvroRuntimeException("Bad index " + fieldPos + " in Put()");
            };
        }
    }
}
