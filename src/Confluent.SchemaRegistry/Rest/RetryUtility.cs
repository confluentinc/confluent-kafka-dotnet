using System;

namespace Confluent.SchemaRegistry
{
    internal static class RetryUtility
    {
        private static readonly Random random = new Random();

        /// <summary>
        /// Calculates the retry delay using exponential backoff with jitter.
        /// </summary>
        /// <param name="baseDelayMs">Base delay in milliseconds</param>
        /// <param name="maxDelayMs">Maximum delay in milliseconds</param>
        /// <param name="retriesAttempted">Number of retries attempted so far</param>
        /// <returns>The calculated delay in milliseconds</returns>
        public static int CalculateRetryDelay(int baseDelayMs, int maxDelayMs, int retriesAttempted)
        {
            double jitter;
            lock (random) {
                jitter = random.NextDouble();
            }
            return Convert.ToInt32(Math.Min(jitter * Math.Pow(2, retriesAttempted) * baseDelayMs, maxDelayMs));
        }

        /// <summary>
        ///     The delay before the next attempt. A Retry-After wait replaces the usual backoff,
        ///     plus up to 10% jitter so clients throttled together don't retry together. It never
        ///     exceeds the maximum delay; a longer one is cut to within 10% below it, and baseDelayMs
        ///     is not used. Without one (retryAfter null, or under a millisecond), the usual
        ///     backoff applies.
        /// </summary>
        public static int CalculateRetryDelay(int baseDelayMs, int maxDelayMs, int retriesAttempted, TimeSpan? retryAfter)
        {
            // Under a millisecond (zero, or a date already past) would retry at once with no jitter
            if (retryAfter == null || retryAfter.Value < TimeSpan.FromMilliseconds(1))
            {
                return CalculateRetryDelay(baseDelayMs, maxDelayMs, retriesAttempted);
            }
            // Never negative: Task.Delay(-1) waits forever, and other negative values throw
            if (maxDelayMs <= 0)
            {
                return 0;
            }
            // Compared as TimeSpans: a server may ask for more milliseconds than an int holds
            if (retryAfter.Value >= TimeSpan.FromMilliseconds(maxDelayMs))
            {
                // Jittered below the maximum, else every client cut to it would retry at once
                return maxDelayMs - JitterUpTo(maxDelayMs / 10);
            }
            // Below maxDelayMs, so it fits in an int; a sub-millisecond part is dropped
            int retryAfterMs = (int)(retryAfter.Value.Ticks / TimeSpan.TicksPerMillisecond);
            // Bounded by the headroom below the maximum before sampling: clamping a sampled
            // delay instead would pile retries up at exactly the maximum
            return retryAfterMs + JitterUpTo(Math.Min(retryAfterMs / 10, maxDelayMs - retryAfterMs));
        }

        private static int JitterUpTo(int maxJitterMs)
        {
            if (maxJitterMs <= 0)
            {
                return 0;
            }
            lock (random) {
                return random.Next(maxJitterMs + 1); // at most int.MaxValue / 10, so no overflow
            }
        }
    }
} 