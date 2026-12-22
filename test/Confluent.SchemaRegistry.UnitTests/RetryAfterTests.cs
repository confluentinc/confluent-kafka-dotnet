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
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Net.Sockets;
using System.Reflection;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Xunit;

namespace Confluent.SchemaRegistry.UnitTests
{
    /// <summary>
    ///     Retry-After support: parsing the header, the wait it gives, and how RestService
    ///     retries with it. Internals are reached by reflection, as in RestServiceTests.
    /// </summary>
    public class RetryAfterTests
    {
        // A Wednesday. Dates in the tests are 10 s after it.
        private static readonly DateTimeOffset Now = new DateTimeOffset(2026, 10, 21, 7, 28, 0, TimeSpan.Zero);
        private static readonly TimeSpan MaxTimeSpanSeconds =
            TimeSpan.FromTicks(TimeSpan.MaxValue.Ticks / TimeSpan.TicksPerSecond * TimeSpan.TicksPerSecond);

        #region Parsing

        [Theory]
        [InlineData("5", 5L)]
        [InlineData("0", 0L)]
        [InlineData("007", 7L)]
        [InlineData("0000000000000000000000005", 5L)] // more digits than a long has: not too long
        [InlineData(" 5 ", 5L)]
        [InlineData("\t5\t", 5L)]
        [InlineData("2147483647", 2147483647L)]
        [InlineData("2147483648", 2147483648L)]   // beyond int: HttpClient has no typed value
        [InlineData("922337203685", 922337203685L)] // the most whole seconds a TimeSpan holds
        public void Seconds(string value, long expectedSeconds)
        {
            Assert.Equal(TimeSpan.FromTicks(expectedSeconds * TimeSpan.TicksPerSecond), FromHeader(value));
        }

        [Theory]
        [InlineData("922337203686")]
        [InlineData("99999999999999999999999")]
        public void TooManySecondsIsTheLongestWait(string value)
        {
            Assert.Equal(TimeSpan.MaxValue, FromHeader(value));
        }

        [Theory]
        [InlineData("999999999999999999")]   // 18 digits: parsed, then beyond a TimeSpan
        [InlineData("9999999999999999999")]  // 19 digits: beyond a long, so never parsed as one
        [InlineData("9223372036854775807")]  // long.MaxValue
        [InlineData("9223372036854775808")]  // long.MaxValue + 1
        public void NumbersAroundTheLargestLong(string value)
        {
            Assert.Equal(TimeSpan.MaxValue, FromHeader(value));
        }

        [Fact]
        public void RawValueIsTrimmedAndTheNameIsCaseInsensitive()
        {
            using var response = new HttpResponseMessage(HttpStatusCode.TooManyRequests);
            response.Headers.TryAddWithoutValidation("retry-after", " \t2147483648\t ");
            Assert.Equal(TimeSpan.FromSeconds(2147483648L), From(response, Now));
        }

        [Fact]
        public void TenThousandDigits()
        {
            Assert.Equal(TimeSpan.MaxValue, FromHeader(new string('9', 10000)));
            Assert.Equal(TimeSpan.FromSeconds(5), FromHeader(new string('0', 10000) + "5"));
        }

        [Theory]
        [InlineData("Wed, 21 Oct 2026 07:28:10 GMT")]      // IMF-fixdate
        [InlineData("Wednesday, 21-Oct-26 07:28:10 GMT")]  // obsolete RFC 850
        [InlineData("Wed Oct 21 07:28:10 2026")]           // obsolete asctime, which has no zone
        [InlineData("Wed, 21 Oct 2026 10:28:10 +0300")]    // HttpClient also takes an offset
        [InlineData("Wed, 21 Oct 2026 07:28:10 UTC")]
        public void Dates(string value)
        {
            Assert.Equal(TimeSpan.FromSeconds(10), FromHeader(value));
        }

        [Theory]
        [InlineData("Wed, 21 Oct 2026 07:28:00 GMT")] // now
        [InlineData("Wed, 21 Oct 2026 07:27:00 GMT")] // past
        [InlineData("Tue, 21 Oct 1969 07:28:10 GMT")]
        public void DateNotInTheFutureIsZero(string value)
        {
            Assert.Equal(TimeSpan.Zero, FromHeader(value));
        }

        [Fact]
        public void DateFarInTheFuture()
        {
            Assert.Equal(new DateTimeOffset(9999, 12, 31, 23, 59, 59, TimeSpan.Zero) - Now,
                FromHeader("Fri, 31 Dec 9999 23:59:59 GMT"));
        }

        [Theory]
        [InlineData("")]
        [InlineData("   ")]
        [InlineData("-5")]
        [InlineData("+5")]
        [InlineData("-0")]
        [InlineData("1.5")]
        [InlineData("5s")]
        [InlineData("5 0")]
        [InlineData("5, 10")]
        [InlineData("\"5\"")]
        [InlineData("1e3")]
        [InlineData("0x5")]
        [InlineData("5;")]
        [InlineData("120 (two minutes)")]
        [InlineData("\u0665")]              // ARABIC-INDIC DIGIT FIVE
        [InlineData("\u00a05\u00a0")]       // non-breaking spaces
        [InlineData("soon")]
        [InlineData("2026-10-21T07:28:10Z")]
        [InlineData("Wed, 32 Oct 2026 07:28:10 GMT")]
        [InlineData("Wed, 21 Oct 2026 25:28:10 GMT")]
        [InlineData("Wed, 21 Oct 2026 07:28:10 GMT junk")]
        [InlineData("Wed, 21 Oct 2026 07:28:10 PST")]
        [InlineData("Wednesday, 21-Oct-26 07:28:10 PST")]
        [InlineData("Mon, 21 Oct 2026 07:28:10 GMT")] // weekday contradicts the date
        [InlineData("wed, 21 oct 2026 07:28:10 gmt")]
        [InlineData("Wed, 21 Oct 2026 07:28:10.5 GMT")]
        public void InvalidValueIsNoHint(string value)
        {
            Assert.Null(FromHeader(value));
        }

        [Fact]
        public void MissingHeaderIsNoHint()
        {
            using var response = new HttpResponseMessage(HttpStatusCode.TooManyRequests);
            Assert.Null(From(response, Now));
        }

        [Theory]
        // As in the Java and Go clients, the first header decides, on both the typed and raw paths.
        [InlineData("5", "10", 5L)]
        [InlineData("5", "soon", 5L)]
        [InlineData("soon", "5", -1L)]
        [InlineData("2147483648", "5", 2147483648L)]
        [InlineData("2147483648", "9", 2147483648L)]
        public void FirstOfTwoHeadersWins(string first, string second, long expectedSeconds)
        {
            using var response = new HttpResponseMessage(HttpStatusCode.TooManyRequests);
            response.Headers.TryAddWithoutValidation("Retry-After", first);
            response.Headers.TryAddWithoutValidation("Retry-After", second);
            Assert.Equal(expectedSeconds < 0 ? (TimeSpan?)null : TimeSpan.FromTicks(expectedSeconds * TimeSpan.TicksPerSecond),
                From(response, Now));
        }

        [Fact]
        public void TwoDatesInOneHeaderIsNoHint()
        {
            Assert.Null(FromHeader("Wed, 21 Oct 2026 07:28:10 GMT, Wed, 21 Oct 2026 07:28:20 GMT"));
        }

        [Fact]
        public void DatesDoNotDependOnTheLocalTimeZone()
        {
            // A date read as local time would be off by the zone's offset. This only proves
            // something when the suite runs in a zone other than UTC, e.g. TZ=Asia/Kolkata.
            var expected = new DateTimeOffset(2026, 10, 21, 7, 28, 10, TimeSpan.Zero);
            foreach (var value in new[]
                     {
                         "Wed, 21 Oct 2026 07:28:10 GMT",
                         "Wednesday, 21-Oct-26 07:28:10 GMT",
                         "Wed Oct 21 07:28:10 2026",
                         "Wed, 21 Oct 2026 07:28:10",
                     })
            {
                Assert.Equal(expected - Now, FromHeader(value));
            }
        }

        [Fact]
        public void FromUsesTheCurrentTime()
        {
            var inTenSeconds = DateTimeOffset.UtcNow.AddSeconds(10);
            using var response = new HttpResponseMessage(HttpStatusCode.TooManyRequests);
            response.Headers.TryAddWithoutValidation("Retry-After", inTenSeconds.ToString("r", CultureInfo.InvariantCulture));
            var wait = (TimeSpan?)FromNowMethod.Invoke(null, new object[] { response });
            // The header drops the fraction of a second, and some time passes.
            Assert.InRange(wait.Value, TimeSpan.FromSeconds(8), TimeSpan.FromSeconds(10));
        }

        [Fact]
        public void ParsePrefersTheTypedValue()
        {
            Assert.Equal(TimeSpan.FromSeconds(3), Parse(TimeSpan.FromSeconds(3), null, "9", Now));
            Assert.Equal(TimeSpan.FromSeconds(10), Parse(null, Now.AddSeconds(10), "9", Now));
            Assert.Equal(TimeSpan.Zero, Parse(null, Now.AddSeconds(-10), null, Now));
            Assert.Equal(TimeSpan.FromSeconds(9), Parse(null, null, "9", Now));
            Assert.Null(Parse(null, null, null, Now));
        }

        #endregion

        #region The wait

        [Theory]
        // retriesAttempted, maxDelayMs, retryAfter (ms; -1 for none), lowest, highest
        [InlineData(0, 20000, -1, 0, 1000)]        // no hint: the usual backoff
        [InlineData(2, 20000, -1, 0, 4000)]
        [InlineData(5, 20000, -1, 0, 20000)]
        [InlineData(0, 20000, 5000, 5000, 5500)]   // a hint replaces it, with up to 10% jitter
        [InlineData(5, 20000, 5000, 5000, 5500)]   // whatever the attempt
        [InlineData(0, 20000, 1, 1, 1)]
        [InlineData(0, 20000, 19500, 19500, 20000)] // jitter bounded by the headroom
        [InlineData(0, 20000, 20000, 18000, 20000)] // at the maximum: within 10% below it
        [InlineData(0, 20000, 3600000, 18000, 20000)]
        [InlineData(0, 5, 1000, 5, 5)]             // too small a maximum to jitter
        [InlineData(0, 0, 1000, 0, 0)]             // never negative...
        [InlineData(0, -1, 1000, 0, 0)]            // ...as Task.Delay(-1) would wait forever
        [InlineData(0, -20000, 1000, 0, 0)]        // ...and other negative values throw
        [InlineData(0, int.MinValue, 1000, 0, 0)]
        [InlineData(0, int.MaxValue, 5000, 5000, 5500)]
        public void Delay(int retriesAttempted, int maxDelayMs, int retryAfterMs, int lowest, int highest)
        {
            TimeSpan? retryAfter = retryAfterMs < 0 ? (TimeSpan?)null : TimeSpan.FromMilliseconds(retryAfterMs);
            for (int n = 0; n < 200; n++)
            {
                Assert.InRange(CalculateRetryDelay(1000, maxDelayMs, retriesAttempted, retryAfter), lowest, highest);
            }
        }

        [Fact]
        public void UnderAMillisecondIsNoHint()
        {
            // 5 attempts in, the backoff is anywhere up to the maximum, so it is told apart
            // from a hint by sampling.
            var delays = Enumerable.Range(0, 200)
                .Select(_ => CalculateRetryDelay(1000, 20000, 5, TimeSpan.FromTicks(9999))).ToList();
            Assert.Contains(delays, d => d > 1000);
            Assert.Equal(0, CalculateRetryDelay(0, 20000, 0, TimeSpan.Zero)); // a 0 ms base backoff
        }

        [Fact]
        public void SubMillisecondPartIsDropped()
        {
            Assert.Equal(1, CalculateRetryDelay(1000, 20000, 0, TimeSpan.FromTicks(15000)));
        }

        [Fact]
        public void LongestHint()
        {
            Assert.InRange(CalculateRetryDelay(1000, 20000, 0, TimeSpan.MaxValue), 18000, 20000);
            Assert.InRange(CalculateRetryDelay(1000, int.MaxValue, 0, TimeSpan.MaxValue),
                int.MaxValue - int.MaxValue / 10, int.MaxValue);
        }

        [Fact]
        public void JitterIsSpreadOverTheWholeRange()
        {
            var delays = Enumerable.Range(0, 2000)
                .Select(_ => CalculateRetryDelay(1000, 20000, 0, TimeSpan.FromSeconds(5))).ToList();
            Assert.Contains(delays, d => d < 5100);
            Assert.Contains(delays, d => d > 5400);
            var capped = Enumerable.Range(0, 2000)
                .Select(_ => CalculateRetryDelay(1000, 20000, 0, TimeSpan.FromHours(1))).ToList();
            Assert.Contains(capped, d => d < 18200);
            Assert.Contains(capped, d => d > 19800);
        }

        [Fact]
        public void HintAtExactlyTheMaximumIsSpreadBelowIt()
        {
            // Else every client told to wait exactly the maximum would retry at the same instant.
            var delays = Enumerable.Range(0, 500)
                .Select(_ => CalculateRetryDelay(1000, 20000, 0, TimeSpan.FromMilliseconds(20000))).ToList();
            Assert.All(delays, d => Assert.InRange(d, 18000, 20000));
            Assert.Contains(delays, d => d < 19000);
        }

        [Fact]
        public void SmallestJitterTakesBothEnds()
        {
            // 10 ms allows 0 or 1 ms of jitter, inclusive at both ends; 9 ms allows none.
            var delays = Enumerable.Range(0, 500)
                .Select(_ => CalculateRetryDelay(1000, 20000, 0, TimeSpan.FromMilliseconds(10))).ToList();
            Assert.Contains(10, delays);
            Assert.Contains(11, delays);
            Assert.All(delays, d => Assert.InRange(d, 10, 11));
            Assert.Equal(9, CalculateRetryDelay(1000, 20000, 0, TimeSpan.FromMilliseconds(9)));
        }

        [Fact]
        public void MaximumOfOneMillisecond()
        {
            Assert.Equal(1, CalculateRetryDelay(1000, 1, 0, TimeSpan.FromSeconds(5)));
        }

        [Fact]
        public void WaitsJustBelowTheMaximumStaySpreadOut()
        {
            // The jitter is bounded by the 500 ms left below the maximum before sampling.
            // Sampling up to 10% and then clamping would put about 74% of these at the maximum.
            int atMaximum = 0;
            for (int n = 0; n < 10000; n++)
            {
                int delay = CalculateRetryDelay(1000, 20000, 0, TimeSpan.FromMilliseconds(19500));
                Assert.InRange(delay, 19500, 20000);
                if (delay == 20000)
                {
                    atMaximum++;
                }
            }
            Assert.True(atMaximum < 100, $"{atMaximum} of 10000 delays were exactly the maximum");
        }

        #endregion

        #region Retrying

        [Theory]
        [InlineData(408)]
        [InlineData(429)]
        [InlineData(500)]
        [InlineData(502)]
        [InlineData(503)]
        [InlineData(504)]
        public async Task EveryRetriableStatusWaitsForRetryAfter(int status)
        {
            var registry = new ScriptedHandler(Respond(status, "1"), Ok());
            var (restService, delays) = NewRestService(3, 20000, registry);

            Assert.Single(await restService.GetSubjectsAsync());

            Assert.Equal(2, registry.Requests);
            Assert.InRange(Assert.Single(delays), 1000, 1100);
        }

        [Fact]
        public async Task DateWaitsUntilThen()
        {
            string inTenSeconds = DateTimeOffset.UtcNow.AddSeconds(10).ToString("r", CultureInfo.InvariantCulture);
            var registry = new ScriptedHandler(Respond(429, inTenSeconds), Ok());
            var (restService, delays) = NewRestService(3, 20000, registry);

            await restService.GetSubjectsAsync();

            Assert.InRange(Assert.Single(delays), 8000, 11000);
        }

        [Fact]
        public async Task LongerWaitIsCutToRetriesMaxWaitMs()
        {
            var registry = new ScriptedHandler(Respond(429, "3600"), Ok());
            var (restService, delays) = NewRestService(3, 2000, registry);

            await restService.GetSubjectsAsync();

            Assert.InRange(Assert.Single(delays), 1800, 2000);
        }

        [Theory]
        [InlineData(null)]
        [InlineData("")]
        [InlineData("0")]
        [InlineData("-5")]
        [InlineData("soon")]
        [InlineData("Wed, 21 Oct 2015 07:28:00 GMT")]
        public async Task WithoutUsableRetryAfterTheUsualBackoffApplies(string retryAfter)
        {
            // retriesWaitMs is 1, so the usual backoff is at most 1 ms on the first retry
            // and 2 ms on the second.
            var registry = new ScriptedHandler(Respond(503, retryAfter), Respond(503, retryAfter), Ok());
            var (restService, delays) = NewRestService(3, 20000, registry);

            await restService.GetSubjectsAsync();

            Assert.Equal(3, registry.Requests);
            Assert.Equal(2, delays.Count);
            Assert.InRange(delays[0], 0, 1);
            Assert.InRange(delays[1], 0, 2);
        }

        [Fact]
        public async Task RetryAfterDoesNotChangeTheNumberOfAttempts()
        {
            // MaxRetries is the number of attempts in all.
            var registry = new ScriptedHandler(Respond(503, "1"), Respond(503, "1"), Respond(429, "7"));
            var (restService, delays) = NewRestService(3, 20000, registry);

            var e = await Assert.ThrowsAsync<SchemaRegistryException>(() => restService.GetSubjectsAsync());

            Assert.Equal(3, registry.Requests);
            // No wait follows the last attempt, whatever it asks for.
            Assert.Equal(2, delays.Count);
            Assert.All(delays, d => Assert.InRange(d, 1000, 1100));
            // The exception is from the last response, with its Retry-After.
            Assert.Equal((HttpStatusCode)429, e.Status);
            Assert.Equal(42901, e.ErrorCode);
            Assert.Equal(TimeSpan.FromSeconds(7), e.RetryAfter);
        }

        [Fact]
        public async Task OneAttemptNeverWaits()
        {
            var registry = new ScriptedHandler(Respond(429, "5"));
            var (restService, delays) = NewRestService(1, 20000, registry);

            var e = await Assert.ThrowsAsync<SchemaRegistryException>(() => restService.GetSubjectsAsync());

            Assert.Equal(1, registry.Requests);
            Assert.Empty(delays);
            Assert.Equal(TimeSpan.FromSeconds(5), e.RetryAfter);
        }

        [Fact]
        public async Task MaxRetriesZeroIsStillOneAttempt()
        {
            var registry = new ScriptedHandler(Respond(503, "5"));
            var (restService, delays) = NewRestService(0, 20000, registry);

            var e = await Assert.ThrowsAsync<SchemaRegistryException>(() => restService.GetSubjectsAsync());

            Assert.Equal(1, registry.Requests);
            Assert.Empty(delays);
            Assert.Equal(TimeSpan.FromSeconds(5), e.RetryAfter);
        }

        [Fact]
        public async Task NetworkErrorThenThrottlingOnOneUrl()
        {
            // A network error keeps the usual backoff (at most 1 ms here); the 429 after it
            // waits for its Retry-After.
            var registry = new ScriptedHandler(
                () => throw new HttpRequestException("connection reset"), Respond(429, "1"), Ok());
            var (restService, delays) = NewRestService(3, 20000, registry);

            Assert.Single(await restService.GetSubjectsAsync());

            Assert.Equal(3, registry.Requests);
            Assert.Equal(2, delays.Count);
            Assert.InRange(delays[0], 0, 1);
            Assert.InRange(delays[1], 1000, 1100);
        }

        [Fact]
        public async Task ThrottlingThenNetworkErrorOnOneUrl()
        {
            // The earlier Retry-After does not carry over to the network error's retry, which
            // keeps the usual backoff (at most 2 ms on the second retry here).
            var registry = new ScriptedHandler(
                Respond(429, "1"), () => throw new HttpRequestException("connection reset"), Ok());
            var (restService, delays) = NewRestService(3, 20000, registry);

            Assert.Single(await restService.GetSubjectsAsync());

            Assert.Equal(2, delays.Count);
            Assert.InRange(delays[0], 1000, 1100);
            Assert.InRange(delays[1], 0, 2);
        }

        [Fact]
        public async Task UnauthorizedWithUnparseableBodyIsUnchanged()
        {
            // Not a SchemaRegistryException, so nothing to attach Retry-After to: as before.
            var registry = new ScriptedHandler(Respond(401, "5", "<html>Unauthorized</html>"));
            var (restService, delays) = NewRestService(3, 20000, registry);

            var e = await Assert.ThrowsAsync<HttpRequestException>(() => restService.GetSubjectsAsync());

            Assert.IsNotType<SchemaRegistryException>(e);
            Assert.Equal(1, registry.Requests);
            Assert.Empty(delays);
        }

        [Fact]
        public async Task ExceptionBeforeAnyResponseHasNoEarlierRetryAfter()
        {
            // The first URL asks for 5 s; then building the request for the second URL fails
            // in a (custom) authentication provider, before that URL answers anything.
            var first = new ScriptedHandler(Respond(503, "5"));
            var second = new ScriptedHandler(Ok());
            var (restService, _) = NewRestService(1, 20000, new FailingOnSecondCall(), first, second);

            var e = await Assert.ThrowsAsync<SchemaRegistryException>(() => restService.GetSubjectsAsync());

            Assert.Equal(HttpStatusCode.Unauthorized, e.Status);
            Assert.Null(e.RetryAfter);
            Assert.Equal(1, first.Requests);
            Assert.Equal(0, second.Requests);
        }

        [Fact]
        public async Task TimeoutAfterThrottlingIsUnchanged()
        {
            var first = new ScriptedHandler(Respond(503, "5"));
            var second = new ScriptedHandler(() => throw new TaskCanceledException("timed out"));
            var (restService, _) = NewRestService(1, 20000, first, second);

            var e = await Assert.ThrowsAsync<HttpRequestException>(() => restService.GetSubjectsAsync());

            Assert.IsNotType<SchemaRegistryException>(e);
        }

        [Fact]
        public async Task ThrottlingAfterTimeoutCarriesItsRetryAfter()
        {
            var first = new ScriptedHandler(() => throw new TaskCanceledException("timed out"));
            var second = new ScriptedHandler(Respond(503, "3"));
            var (restService, _) = NewRestService(1, 20000, first, second);

            var e = await Assert.ThrowsAsync<SchemaRegistryException>(() => restService.GetSubjectsAsync());

            Assert.Equal(TimeSpan.FromSeconds(3), e.RetryAfter);
        }

        [Fact]
        public async Task ThrottledUrlIsWaitedOutBeforeFailover()
        {
            // Deliberately as in the Java client: retries are per URL, so a URL's Retry-After
            // is honoured (capped) between its own attempts before the next URL is tried.
            var first = new ScriptedHandler(Respond(503, "20"));
            var second = new ScriptedHandler(Ok());
            var (restService, delays) = NewRestService(3, 20000, first, second);

            Assert.Single(await restService.GetSubjectsAsync());

            Assert.Equal(3, first.Requests);
            Assert.Equal(1, second.Requests);
            Assert.Equal(2, delays.Count);
            Assert.All(delays, d => Assert.InRange(d, 18000, 20000));
        }

        [Fact]
        public async Task RetryAfterDoesNotDelayFailover()
        {
            var first = new ScriptedHandler(Respond(503, "10"));
            var second = new ScriptedHandler(Ok());
            var (restService, delays) = NewRestService(2, 100, first, second);

            Assert.Single(await restService.GetSubjectsAsync());

            Assert.Equal(2, first.Requests);
            Assert.Equal(1, second.Requests);
            // The 10 s wait is cut to 90-100 ms between the attempts on the first URL, and
            // the second URL is tried straight away.
            Assert.InRange(Assert.Single(delays), 90, 100);
        }

        [Fact]
        public async Task ExceptionCarriesTheLastUrlsRetryAfter()
        {
            var first = new ScriptedHandler(Respond(503, "5"));
            var second = new ScriptedHandler(Respond(429, "3"));
            var (restService, _) = NewRestService(1, 20000, first, second);

            var e = await Assert.ThrowsAsync<SchemaRegistryException>(() => restService.GetSubjectsAsync());

            Assert.Equal((HttpStatusCode)429, e.Status);
            Assert.Equal(TimeSpan.FromSeconds(3), e.RetryAfter);
        }

        [Fact]
        public async Task NetworkErrorAfterThrottlingIsUnchanged()
        {
            // The last attempt failed without a response, so it surfaces as before: an
            // HttpRequestException, not a SchemaRegistryException with an earlier Retry-After.
            var first = new ScriptedHandler(Respond(503, "5"));
            var second = new ScriptedHandler(() => throw new HttpRequestException("connection refused"));
            var (restService, _) = NewRestService(1, 20000, first, second);

            var e = await Assert.ThrowsAsync<HttpRequestException>(() => restService.GetSubjectsAsync());

            Assert.IsNotType<SchemaRegistryException>(e);
        }

        [Fact]
        public async Task ThrottlingAfterNetworkErrorCarriesItsRetryAfter()
        {
            var first = new ScriptedHandler(() => throw new HttpRequestException("connection refused"));
            var second = new ScriptedHandler(Respond(503, "3"));
            var (restService, _) = NewRestService(1, 20000, first, second);

            var e = await Assert.ThrowsAsync<SchemaRegistryException>(() => restService.GetSubjectsAsync());

            Assert.Equal(TimeSpan.FromSeconds(3), e.RetryAfter);
        }

        [Theory]
        [InlineData(429, "5", null, 5)]
        [InlineData(404, "5", null, 5)]                           // not retriable
        [InlineData(503, "5", "<html>Unavailable</html>", 5)]     // body not from Schema Registry
        [InlineData(404, "5", "<html>Not Found</html>", 5)]
        [InlineData(503, null, null, -1)]
        [InlineData(503, "soon", null, -1)]
        [InlineData(503, null, "{\"error_code\": 50301, \"message\": \"x\", \"RetryAfter\": 9}", -1)] // the body is not the header
        public async Task ExceptionCarriesRetryAfter(int status, string retryAfter, string body, int expectedSeconds)
        {
            var registry = new ScriptedHandler(Respond(status, retryAfter, body));
            var (restService, _) = NewRestService(1, 20000, registry);

            var e = await Assert.ThrowsAsync<SchemaRegistryException>(() => restService.GetSubjectsAsync());

            Assert.Equal((HttpStatusCode)status, e.Status);
            Assert.Equal(expectedSeconds < 0 ? (TimeSpan?)null : TimeSpan.FromSeconds(expectedSeconds), e.RetryAfter);
        }

        [Fact]
        public async Task NonRetriableStatusIsNotRetried()
        {
            var registry = new ScriptedHandler(Respond(404, "1"), Ok());
            var (restService, delays) = NewRestService(3, 20000, registry);

            var e = await Assert.ThrowsAsync<SchemaRegistryException>(() => restService.GetSubjectsAsync());

            Assert.Equal((HttpStatusCode)404, e.Status);
            Assert.Equal(1, registry.Requests);
            Assert.Empty(delays);
        }

        [Fact]
        public async Task SuccessIgnoresRetryAfter()
        {
            var registry = new ScriptedHandler(Respond(200, "5", "[\"subject-1\"]"));
            var (restService, delays) = NewRestService(3, 20000, registry);

            Assert.Single(await restService.GetSubjectsAsync());

            Assert.Equal(1, registry.Requests);
            Assert.Empty(delays);
        }

        [Fact]
        public async Task RetryResendsTheBody()
        {
            var registry = new ScriptedHandler(Respond(429, "1"), Respond(200, null, "{\"id\": 1}"));
            var (restService, delays) = NewRestService(3, 20000, registry);

            Assert.Equal(1, await restService.RegisterSchemaAsync(
                "subject", new Schema("\"string\"", SchemaType.Avro), false));

            Assert.Equal(2, registry.Bodies.Count);
            Assert.Contains("string", registry.Bodies[0]);
            Assert.Equal(registry.Bodies[0], registry.Bodies[1]);
            Assert.InRange(Assert.Single(delays), 1000, 1100);
        }

        [Fact]
        public async Task CachedClientSurfacesRetryAfterAndDoesNotCacheTheFailure()
        {
            // Through the public client: the exception reaches the caller with its Retry-After,
            // and the failed lookup isn't cached, so the next call goes to Schema Registry again.
            var registry = new ScriptedHandler(
                Respond(429, "5"),
                Respond(200, null, "{\"schema\": \"\\\"string\\\"\"}"));
            using var client = new CachedSchemaRegistryClient(new SchemaRegistryConfig
            {
                Url = Urls(1), MaxRetries = 1, RetriesWaitMs = 1, RetriesMaxWaitMs = 20000
            });
            var restService = (RestService)typeof(CachedSchemaRegistryClient)
                .GetField("restService", BindingFlags.Instance | BindingFlags.NonPublic).GetValue(client);
            var delays = Wire(restService, registry);

            var e = await Assert.ThrowsAsync<SchemaRegistryException>(() => client.GetSchemaAsync(1));
            Assert.Equal((HttpStatusCode)429, e.Status);
            Assert.Equal(TimeSpan.FromSeconds(5), e.RetryAfter);

            var schema = await client.GetSchemaAsync(1);
            Assert.Equal("\"string\"", schema.SchemaString);
            Assert.Equal(2, registry.Requests);
            Assert.Empty(delays);
        }

        [Fact]
        public async Task DekRegistryClientHonoursRetryAfter()
        {
            // DekRestService (client-side field encryption) inherits RestService's retries.
            var registry = new ScriptedHandler(Respond(503, "1"), Respond(200, null, "[\"kek-1\"]"));
            using var dekRestService = new Confluent.SchemaRegistry.Encryption.DekRestService(Urls(1), 5000, null,
                new List<X509Certificate2>(), true, maxRetries: 3, retriesWaitMs: 1, retriesMaxWaitMs: 20000);
            var delays = Wire(dekRestService, registry);

            Assert.Equal(new List<string> { "kek-1" }, await dekRestService.GetKeksAsync(true));

            Assert.Equal(2, registry.Requests);
            Assert.InRange(Assert.Single(delays), 1000, 1100);
        }

        [Fact]
        public async Task OverARealConnection()
        {
            // The header reaches RestService through HttpClient's own handler.
            using var server = new ScriptedHttpServer(
                "HTTP/1.1 429 Too Many Requests\r\nRetry-After: 1\r\nContent-Length: 0\r\n",
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 13\r\n\r\n[\"subject-1\"]");
            using var restService = new RestService(server.Url, 5000, null, new List<X509Certificate2>(), true,
                maxRetries: 3, retriesWaitMs: 1, retriesMaxWaitMs: 20000);
            var delays = RecordDelays(restService);

            Assert.Single(await restService.GetSubjectsAsync());

            Assert.InRange(Assert.Single(delays), 1000, 1100);
        }

        #endregion

        #region Helpers

        private static readonly Type RetryAfterHeaderType =
            typeof(RestService).Assembly.GetType("Confluent.SchemaRegistry.RetryAfterHeader", throwOnError: true);

        private static readonly MethodInfo FromMethod = RetryAfterHeaderType.GetMethod("From",
            BindingFlags.Static | BindingFlags.NonPublic, null, new[] { typeof(HttpResponseMessage), typeof(DateTimeOffset) }, null);

        private static readonly MethodInfo FromNowMethod = RetryAfterHeaderType.GetMethod("From",
            BindingFlags.Static | BindingFlags.NonPublic, null, new[] { typeof(HttpResponseMessage) }, null);

        private static readonly MethodInfo ParseMethod =
            RetryAfterHeaderType.GetMethod("Parse", BindingFlags.Static | BindingFlags.NonPublic);

        private static readonly MethodInfo CalculateRetryDelayMethod = typeof(RestService).Assembly
            .GetType("Confluent.SchemaRegistry.RetryUtility", throwOnError: true)
            .GetMethod("CalculateRetryDelay", BindingFlags.Static | BindingFlags.Public, null,
                new[] { typeof(int), typeof(int), typeof(int), typeof(TimeSpan?) }, null);

        private static TimeSpan? From(HttpResponseMessage response, DateTimeOffset now)
            => (TimeSpan?)FromMethod.Invoke(null, new object[] { response, now });

        private static TimeSpan? FromHeader(string value)
        {
            using var response = new HttpResponseMessage(HttpStatusCode.TooManyRequests);
            response.Headers.TryAddWithoutValidation("Retry-After", value);
            return From(response, Now);
        }

        private static TimeSpan? Parse(TimeSpan? delta, DateTimeOffset? date, string raw, DateTimeOffset now)
            => (TimeSpan?)ParseMethod.Invoke(null, new object[] { delta, date, raw, now });

        private static int CalculateRetryDelay(int baseDelayMs, int maxDelayMs, int retriesAttempted, TimeSpan? retryAfter)
            => (int)CalculateRetryDelayMethod.Invoke(null, new object[] { baseDelayMs, maxDelayMs, retriesAttempted, retryAfter });

        private static Func<HttpResponseMessage> Respond(int status, string retryAfter, string body = null)
            => () =>
            {
                var response = new HttpResponseMessage((HttpStatusCode)status)
                {
                    Content = new StringContent(
                        body ?? $"{{\"error_code\": {status * 100 + 1}, \"message\": \"error {status}\"}}",
                        Encoding.UTF8, "application/json")
                };
                if (retryAfter != null)
                {
                    response.Headers.TryAddWithoutValidation("Retry-After", retryAfter);
                }
                return response;
            };

        private static Func<HttpResponseMessage> Ok() => Respond(200, null, "[\"subject-1\"]");

        /// <summary>
        ///     A RestService over the given handlers, one URL each, whose usual backoff is
        ///     1 ms at first, so any longer wait comes from Retry-After. It records its waits
        ///     instead of sleeping.
        /// </summary>
        private static (RestService, List<int>) NewRestService(int maxRetries, int retriesMaxWaitMs,
            params HttpMessageHandler[] handlers)
            => NewRestService(maxRetries, retriesMaxWaitMs, null, handlers);

        private static (RestService, List<int>) NewRestService(int maxRetries, int retriesMaxWaitMs,
            IAuthenticationHeaderValueProvider authenticationHeaderValueProvider, params HttpMessageHandler[] handlers)
        {
            var restService = new RestService(Urls(handlers.Length), 5000,
                authenticationHeaderValueProvider,
                new List<X509Certificate2>(), true,
                maxRetries: maxRetries, retriesWaitMs: 1, retriesMaxWaitMs: retriesMaxWaitMs);
            return (restService, Wire(restService, handlers));
        }

        private static string Url(int i) => $"http://sr{i}.invalid:8081";

        private static string Urls(int count) => string.Join(",", Enumerable.Range(0, count).Select(Url));

        /// <summary>
        ///     Points a RestService (or a subclass) at the handlers, one per URL, and records its
        ///     waits instead of sleeping.
        /// </summary>
        private static List<int> Wire(RestService restService, params HttpMessageHandler[] handlers)
        {
            var clientsField = typeof(RestService).GetField("clients", BindingFlags.Instance | BindingFlags.NonPublic);
            foreach (var client in (List<HttpClient>)clientsField.GetValue(restService))
            {
                client.Dispose();
            }
            clientsField.SetValue(restService, handlers
                .Select((handler, i) => new HttpClient(handler) { BaseAddress = new Uri(Url(i) + "/") })
                .ToList());
            return RecordDelays(restService);
        }

        private static List<int> RecordDelays(RestService restService)
        {
            var delays = new List<int>();
            typeof(RestService)
                .GetProperty("RetryDelayAsync", BindingFlags.Instance | BindingFlags.NonPublic)
                .SetValue(restService, new Func<int, Task>(delayMs =>
                {
                    lock (delays)
                    {
                        delays.Add(delayMs);
                    }
                    return Task.CompletedTask;
                }));
            return delays;
        }

        /// <summary>
        ///     Authenticates the first request, then fails as a custom provider might.
        /// </summary>
        private sealed class FailingOnSecondCall : IAuthenticationHeaderValueProvider
        {
            private int calls;

            public System.Net.Http.Headers.AuthenticationHeaderValue GetAuthenticationHeader()
                => ++calls == 1
                    ? new System.Net.Http.Headers.AuthenticationHeaderValue("Basic", "dXNlcjpwYXNz")
                    : throw new SchemaRegistryException("token rejected", HttpStatusCode.Unauthorized, 40101);
        }

        /// <summary>
        ///     Answers with its responses in order, repeating the last, and records each request body.
        /// </summary>
        private sealed class ScriptedHandler : HttpMessageHandler
        {
            private readonly Func<HttpResponseMessage>[] script;

            public List<string> Bodies { get; } = new List<string>();

            public int Requests => Bodies.Count;

            public ScriptedHandler(params Func<HttpResponseMessage>[] script) => this.script = script;

            protected override async Task<HttpResponseMessage> SendAsync(
                HttpRequestMessage request, CancellationToken cancellationToken)
            {
                Bodies.Add(request.Content == null ? "" : await request.Content.ReadAsStringAsync());
                return script[Math.Min(Bodies.Count, script.Length) - 1]();
            }
        }

        /// <summary>
        ///     An HTTP server on a raw socket that answers with its responses in order (status line
        ///     and headers, then optionally a blank line and body), repeating the last.
        /// </summary>
        private sealed class ScriptedHttpServer : IDisposable
        {
            private readonly TcpListener listener;
            private readonly Task loop;

            public string Url { get; }

            public ScriptedHttpServer(params string[] responses)
            {
                listener = new TcpListener(IPAddress.Loopback, 0);
                listener.Start();
                Url = $"http://localhost:{((IPEndPoint)listener.LocalEndpoint).Port}";
                loop = Task.Run(async () =>
                {
                    try
                    {
                        for (int n = 0; ; n++)
                        {
                            using var client = await listener.AcceptTcpClientAsync();
                            var stream = client.GetStream();
                            var request = new StringBuilder();
                            var buffer = new byte[1024];
                            while (request.ToString().IndexOf("\r\n\r\n", StringComparison.Ordinal) < 0)
                            {
                                int read = await stream.ReadAsync(buffer, 0, buffer.Length);
                                if (read == 0) break;
                                request.Append(Encoding.ASCII.GetString(buffer, 0, read));
                            }
                            string response = responses[Math.Min(n, responses.Length - 1)];
                            if (!response.Contains("\r\n\r\n"))
                            {
                                response += "\r\n";
                            }
                            var bytes = Encoding.ASCII.GetBytes(response.Replace("\r\n\r\n", "\r\nConnection: close\r\n\r\n"));
                            await stream.WriteAsync(bytes, 0, bytes.Length);
                            await stream.FlushAsync();
                        }
                    }
                    catch
                    {
                        // The listener was stopped.
                    }
                });
            }

            public void Dispose()
            {
                listener.Stop();
                loop.Wait();
            }
        }

        #endregion
    }
}
