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
using System.Linq;
using System.Net.Http;


namespace Confluent.SchemaRegistry
{
    /// <summary>
    ///     Reads the Retry-After response header (RFC 9110 section 10.2.3): a number of
    ///     seconds or an HTTP date. A missing or unusable value is null, so the caller
    ///     falls back to its usual backoff; reading it never throws.
    /// </summary>
    internal static class RetryAfterHeader
    {
        internal const string Name = "Retry-After";

        // The longest wait in whole seconds that a TimeSpan can hold.
        private static readonly long MaxSeconds = TimeSpan.MaxValue.Ticks / TimeSpan.TicksPerSecond;

        /// <summary>
        ///     The wait the response's Retry-After header requests, or null if it has none usable.
        /// </summary>
        internal static TimeSpan? From(HttpResponseMessage response)
            => From(response, DateTimeOffset.UtcNow);

        internal static TimeSpan? From(HttpResponseMessage response, DateTimeOffset now)
        {
            // The typed value is HttpClient's own parse. Its dates are read as an exact
            // instant, whatever the local time zone. It has no value for a number of seconds
            // beyond int.MaxValue, so the raw value is read for those.
            try
            {
                var typed = response.Headers.RetryAfter;
                string raw = typed == null && response.Headers.TryGetValues(Name, out var values)
                    ? values.FirstOrDefault()
                    : null;
                return Parse(typed?.Delta, typed?.Date, raw, now);
            }
            catch (Exception)
            {
                // Every response is read, successful ones included: a header that can't be
                // read must not fail a request that would otherwise work. It is no hint.
                return null;
            }
        }

        /// <summary>
        ///     The wait requested by a parsed delta or date (zero for a date already past), or
        ///     else by a raw value made of ASCII digits only; null if none is given.
        /// </summary>
        internal static TimeSpan? Parse(TimeSpan? delta, DateTimeOffset? date, string raw, DateTimeOffset now)
        {
            if (delta.HasValue)
            {
                return delta.Value;
            }
            if (date.HasValue)
            {
                var until = date.Value - now;
                return until < TimeSpan.Zero ? TimeSpan.Zero : until;
            }
            return ParseSeconds(raw);
        }

        /// <summary>
        ///     A number of seconds made of the ASCII digits 0-9 only (unlike long.Parse, which also
        ///     accepts a sign and other whitespace), saturating at TimeSpan.MaxValue; else null.
        /// </summary>
        private static TimeSpan? ParseSeconds(string raw)
        {
            string value = raw?.Trim(' ', '\t'); // the whitespace HTTP allows
            if (string.IsNullOrEmpty(value) || !value.All(c => c >= '0' && c <= '9'))
            {
                return null;
            }
            string digits = value.TrimStart('0');
            if (digits.Length == 0)
            {
                return TimeSpan.Zero;
            }
            // Any number this long is beyond MaxSeconds (12 digits): too long a wait, not invalid.
            if (digits.Length > 18)
            {
                return TimeSpan.MaxValue;
            }
            long seconds = long.Parse(digits, System.Globalization.CultureInfo.InvariantCulture);
            return seconds > MaxSeconds
                ? TimeSpan.MaxValue
                : TimeSpan.FromTicks(seconds * TimeSpan.TicksPerSecond);
        }
    }
}
