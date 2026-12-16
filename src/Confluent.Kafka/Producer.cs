// Copyright 2016-2018 Confluent Inc.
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
using System.Linq;
using System.Runtime.InteropServices;
using System.Threading;
using System.Threading.Tasks;
using Confluent.Kafka.Impl;
using Confluent.Kafka.Internal;
using Confluent.Kafka.Internal.OAuthBearer;


namespace Confluent.Kafka
{
    /// <summary>
    ///     A high level producer with serialization capability.
    /// </summary>
    internal class Producer<TKey, TValue> : IProducer<TKey, TValue>, IClient
    {
        internal class Config
        {
            public IEnumerable<KeyValuePair<string, string>> config;
            public Action<Error> errorHandler;
            public Action<LogMessage> logHandler;
            public Action<string> statisticsHandler;
            public Action<string> oAuthBearerTokenRefreshHandler;
            public Dictionary<string, PartitionerDelegate> partitioners;
            public PartitionerDelegate defaultPartitioner;
        }

        private ISerializer<TKey> keySerializer;
        private ISerializer<TValue> valueSerializer;
        private IAsyncSerializer<TKey> asyncKeySerializer;
        private IAsyncSerializer<TValue> asyncValueSerializer;

        private static readonly Dictionary<Type, object> defaultSerializers = new Dictionary<Type, object>
        {
            { typeof(Null), Serializers.Null },
            { typeof(int), Serializers.Int32 },
            { typeof(long), Serializers.Int64 },
            { typeof(string), Serializers.Utf8 },
            { typeof(float), Serializers.Single },
            { typeof(double), Serializers.Double },
            { typeof(byte[]), Serializers.ByteArray }
        };

        private int cancellationDelayMaxMs;
        private bool disposeHasBeenCalled = false;
        private object disposeHasBeenCalledLockObj = new object();

        private bool manualPoll = false;
        private bool enableDeliveryReports = true;
        private bool enableDeliveryReportKey = true;
        private bool enableDeliveryReportValue = true;
        private bool enableDeliveryReportTimestamp = true;
        private bool enableDeliveryReportHeaders = true;
        private bool enableDeliveryReportPersistedStatus = true;

        private SafeKafkaHandle ownedKafkaHandle;

        /// <summary>
        ///     The maximum period of time a serializer's cluster id resolver waits
        ///     for the Kafka cluster id, each time the serializer resolves it for
        ///     an association lookup.
        /// </summary>
        private const int ClusterIdTimeoutMs = 60000;

        // Whether the key/value serializer was constructed by this producer from a
        // builder, and is therefore disposed along with it.
        private bool ownsKeySerializer;
        private bool ownsValueSerializer;
        private Handle borrowedHandle;

        // Client name captured from the native handle while no handle is assigned yet
        // (i.e. for log callbacks raised from within rd_kafka_new).
        private volatile string nameDuringConstruction;

        // The configuration this producer was constructed with, carried on its
        // Handle so that a dependent producer can hand it to serializer builders.
        private IEnumerable<KeyValuePair<string, string>> clientConfig;

        private SafeKafkaHandle KafkaHandle
            => ownedKafkaHandle != null 
                ? ownedKafkaHandle
                : borrowedHandle.LibrdkafkaHandle;

        private List<GCHandle> partitionerHandles = new List<GCHandle>();

        private Task callbackTask;
        private CancellationTokenSource callbackCts;

        private int eventsServedCount = 0;
        private object pollSyncObj = new object();

        private Task StartPollTask(CancellationToken ct)
            => Task.Factory.StartNew(() =>
                {
                    try
                    {
                        while (true)
                        {
                            ct.ThrowIfCancellationRequested();
                            int eventsServedCount_ = ownedKafkaHandle.Poll((IntPtr)cancellationDelayMaxMs);
                            if (this.handlerException != null)
                            {
                                errorHandler?.Invoke(new Error(ErrorCode.Local_Application, handlerException.ToString()));
                                this.handlerException = null;
                            }

                            // note: lock {} is equivalent to Monitor.Enter then Monitor.Exit 
                            if (eventsServedCount_ > 0)
                            {
                                lock (pollSyncObj)
                                {
                                    this.eventsServedCount += eventsServedCount_;
                                    Monitor.Pulse(pollSyncObj);
                                }
                            }
                        }
                    }
                    catch (OperationCanceledException) {}
                }, ct, TaskCreationOptions.LongRunning, TaskScheduler.Default);


        // .NET Exceptions are not propagated through native code, so we need to
        // do this book keeping explicitly.
        private Exception handlerException = null;


        private Action<Error> errorHandler;
        private Librdkafka.ErrorDelegate errorCallbackDelegate;
        private void ErrorCallback(IntPtr rk, ErrorCode err, string reason, IntPtr opaque)
        {
            // Ensure registered handlers are never called as a side-effect of Dispose/Finalize (prevents deadlocks in common scenarios).
            if (ownedKafkaHandle.IsClosed) { return; }

            try
            {
                errorHandler?.Invoke(KafkaHandle.CreatePossiblyFatalError(err, reason));
            }
            catch (Exception)
            {
                // Eat any exception thrown by user log handler code.
            }
        }


        private Action<string> statisticsHandler;
        private Librdkafka.StatsDelegate statisticsCallbackDelegate;
        private int StatisticsCallback(IntPtr rk, IntPtr json, UIntPtr json_len, IntPtr opaque)
        {
            // Ensure registered handlers are never called as a side-effect of Dispose/Finalize (prevents deadlocks in common scenarios).
            if (ownedKafkaHandle.IsClosed) { return 0; }

            try
            {
                statisticsHandler?.Invoke(Util.Marshal.PtrToStringUTF8(json));
            }
            catch (Exception e)
            {
                handlerException = e;
            }

            return 0; // instruct librdkafka to immediately free the json ptr.
        }

        private Action<string> oAuthBearerTokenRefreshHandler;
        private Librdkafka.OAuthBearerTokenRefreshDelegate oAuthBearerTokenRefreshCallbackDelegate;
        private void OAuthBearerTokenRefreshCallback(IntPtr rk, IntPtr oauthbearer_config, IntPtr opaque)
        {
            // Ensure registered handlers are never called as a side-effect of Dispose/Finalize (prevents deadlocks in common scenarios).
            if (ownedKafkaHandle.IsClosed) { return; }

            try
            {
                oAuthBearerTokenRefreshHandler?.Invoke(Util.Marshal.PtrToStringUTF8(oauthbearer_config));
            }
            catch (Exception e)
            {
                handlerException = e;
            }
        }


        private Action<LogMessage> logHandler;
        private object loggerLockObj = new object();
        private Librdkafka.LogDelegate logCallbackDelegate;
        private void LogCallback(IntPtr rk, SyslogLevel level, string fac, string buf)
        {
            // Ensure registered handlers are never called as a side-effect of Dispose/Finalize (prevents deadlocks in common scenarios).
            // Note: kafkaHandle can be null if the callback is during construction (in that case, we want the delegate to run).
            if (ownedKafkaHandle != null && ownedKafkaHandle.IsClosed) { return; }
            try
            {
                var name = Util.Marshal.PtrToStringUTF8(Librdkafka.name(rk));
                if (ownedKafkaHandle == null) { nameDuringConstruction = name; }
                logHandler?.Invoke(new LogMessage(name, level, fac, buf));
            }
            catch (Exception)
            {
                // Eat any exception thrown by user log handler code.
            }
        }

        private Librdkafka.DeliveryReportDelegate DeliveryReportCallback;

        private void DeliveryReportCallbackImpl(IntPtr rk, IntPtr rkmessage, IntPtr opaque)
        {
            // Ensure registered handlers are never called as a side-effect of Dispose/Finalize (prevents deadlocks in common scenarios).
            if (ownedKafkaHandle.IsClosed) { return; }

            try
            {
                var msg = Util.Marshal.PtrToStructure<rd_kafka_message>(rkmessage);

                // the msg._private property has dual purpose. Here, it is an opaque pointer set
                // by Topic.Produce to be an IDeliveryHandler. When Consuming, it's for internal
                // use (hence the name).
                if (msg._private == IntPtr.Zero)
                {
                    // Note: this can occur if the ProduceAsync overload that accepts a DeliveryHandler
                    // was used and the delivery handler was set to null.
                    return;
                }

                var gch = GCHandle.FromIntPtr(msg._private);
                var deliveryHandler = (IDeliveryHandler) gch.Target;
                gch.Free();

                Headers headers = null;
                if (this.enableDeliveryReportHeaders) 
                {
                    headers = new Headers();
                    Librdkafka.message_headers(rkmessage, out IntPtr hdrsPtr);
                    if (hdrsPtr != IntPtr.Zero)
                    {
                        for (var i=0; ; ++i)
                        {
                            var err = Librdkafka.header_get_all(hdrsPtr, (IntPtr)i, out IntPtr namep, out IntPtr valuep, out IntPtr sizep);
                            if (err != ErrorCode.NoError)
                            {
                                break;
                            }
                            var headerName = Util.Marshal.PtrToStringUTF8(namep);
                            byte[] headerValue = null;
                            if (valuep != IntPtr.Zero)
                            {
                                headerValue = new byte[(int)sizep];
                                Marshal.Copy(valuep, headerValue, 0, (int)sizep);
                            }
                            headers.Add(headerName, headerValue);
                        }
                    }
                }

                int timestampType = (int)TimestampType.NotAvailable;
                long timestamp = 0;
                if (enableDeliveryReportTimestamp)
                {
                    timestamp = Librdkafka.message_timestamp(rkmessage, out timestampType);
                }

                PersistenceStatus messageStatus = PersistenceStatus.PossiblyPersisted;
                if (enableDeliveryReportPersistedStatus)
                {
                    messageStatus = Librdkafka.message_status(rkmessage);
                }

                deliveryHandler.HandleDeliveryReport(
                    new DeliveryReport<Null, Null>
                    {
                        // Topic is not set here in order to avoid the marshalling cost.
                        // Instead, the delivery handler is expected to cache the topic string.
                        Partition = msg.partition, 
                        Offset = msg.offset, 
                        Error = KafkaHandle.CreatePossiblyFatalError(msg.err, null),
                        Status = messageStatus,
                        Message = new Message<Null, Null> { Timestamp = new Timestamp(timestamp, (TimestampType)timestampType), Headers = headers }
                    }
                );
            }
            catch (Exception e)
            {
                handlerException = e;
            }
        }

        private void ProduceImpl(
            string topic,
            byte[] val, int valOffset, int valLength,
            byte[] key, int keyOffset, int keyLength,
            Timestamp timestamp,
            Partition partition,
            IReadOnlyList<IHeader> headers,
            IDeliveryHandler deliveryHandler)
        {
            if (timestamp.Type != TimestampType.CreateTime)
            {
                if (timestamp != Timestamp.Default)
                {
                    throw new ArgumentException("Timestamp must be either Timestamp.Default, or Timestamp.CreateTime.");
                }
            }

            ErrorCode err;
            if (this.enableDeliveryReports && deliveryHandler != null)
            {
                // Passes the TaskCompletionSource to the delivery report callback via the msg_opaque pointer

                // Note: There is a level of indirection between the GCHandle and
                // physical memory address. GCHandle.ToIntPtr doesn't get the
                // physical address, it gets an id that refers to the object via
                // a handle-table.
                var gch = GCHandle.Alloc(deliveryHandler);
                var ptr = GCHandle.ToIntPtr(gch);

                err = KafkaHandle.Produce(
                    topic,
                    val, valOffset, valLength,
                    key, keyOffset, keyLength,
                    partition.Value,
                    timestamp.UnixTimestampMs,
                    headers,
                    ptr);

                if (err != ErrorCode.NoError)
                {
                    // note: freed in the delivery handler callback otherwise.
                    gch.Free();
                }
            }
            else
            {
                err = KafkaHandle.Produce(
                    topic,
                    val, valOffset, valLength,
                    key, keyOffset, keyLength,
                    partition.Value,
                    timestamp.UnixTimestampMs,
                    headers,
                    IntPtr.Zero);
            }

            if (err != ErrorCode.NoError)
            {
                throw new KafkaException(KafkaHandle.CreatePossiblyFatalError(err, null));
            }
        }

        private void ProduceImpl(
            string topic,
            ReadOnlySpan<byte> val,
            ReadOnlySpan<byte> key,
            Timestamp timestamp,
            Partition partition,
            IReadOnlyList<IHeader> headers,
            IDeliveryHandler deliveryHandler)
        {
            if (timestamp.Type != TimestampType.CreateTime)
            {
                if (timestamp != Timestamp.Default)
                {
                    throw new ArgumentException("Timestamp must be either Timestamp.Default, or Timestamp.CreateTime.");
                }
            }

            ErrorCode err;
            if (this.enableDeliveryReports && deliveryHandler != null)
            {
                var gch = GCHandle.Alloc(deliveryHandler);
                var ptr = GCHandle.ToIntPtr(gch);

                err = KafkaHandle.Produce(
                    topic,
                    val,
                    key,
                    partition.Value,
                    timestamp.UnixTimestampMs,
                    headers,
                    ptr);

                if (err != ErrorCode.NoError)
                {
                    gch.Free();
                }
            }
            else
            {
                err = KafkaHandle.Produce(
                    topic,
                    val,
                    key,
                    partition.Value,
                    timestamp.UnixTimestampMs,
                    headers,
                    IntPtr.Zero);
            }

            if (err != ErrorCode.NoError)
            {
                throw new KafkaException(KafkaHandle.CreatePossiblyFatalError(err, null));
            }
        }


        /// <inheritdoc/>
        public int Poll(TimeSpan timeout)
        {
            if (manualPoll)
            {
                return this.KafkaHandle.Poll((IntPtr)timeout.TotalMillisecondsAsInt());
            }

            lock (pollSyncObj)
            {
                if (eventsServedCount == 0)
                {
                    Monitor.Wait(pollSyncObj, timeout);
                }

                var result = eventsServedCount;
                eventsServedCount = 0;
                return result;
            }
        }


        /// <inheritdoc/>
        public int Flush(TimeSpan timeout)
        {
            var result = KafkaHandle.Flush(timeout.TotalMillisecondsAsInt());
            if (this.handlerException != null)
            {
                errorHandler?.Invoke(new Error(ErrorCode.Local_Application, handlerException.ToString()));
                var ex = this.handlerException;
                this.handlerException = null;
            }
            return result;
        }


        /// <inheritdoc/>
        public void Flush(CancellationToken cancellationToken)
        {
            while (true)
            {
                int result = KafkaHandle.Flush(100);
                if (this.handlerException != null)
                {
                    errorHandler?.Invoke(new Error(ErrorCode.Local_Application, handlerException.ToString()));
                    var ex = this.handlerException;
                    this.handlerException = null;
                }

                if (result == 0)
                {
                    return;
                }
                if (cancellationToken.IsCancellationRequested)
                {
                    // TODO: include flush number in exception.
                    throw new OperationCanceledException();
                }
            }
        }

        
        /// <inheritdoc/>
        public void Dispose()
        {
            Dispose(true);
            GC.SuppressFinalize(this);
        }


        /// <summary>
        ///     Releases the unmanaged resources used by the
        ///     <see cref="Producer{TKey,TValue}" />
        ///     and optionally disposes the managed resources.
        /// </summary>
        /// <param name="disposing">
        ///     true to release both managed and unmanaged resources;
        ///     false to release only unmanaged resources.
        /// </param>
        protected virtual void Dispose(bool disposing)
        {
            // Calling Dispose a second or subsequent time should be a no-op.
            lock (disposeHasBeenCalledLockObj)
            { 
                if (disposeHasBeenCalled) { return; }
                disposeHasBeenCalled = true;
            }

            if (disposing)
            {
                // Serializers this producer constructed from a builder are owned by
                // it, so they are released here - whether or not the handle is its
                // own. Serializers supplied by the application remain the
                // application's responsibility.
                DisposeOwnedSerializers();
            }

            // do nothing else if we borrowed a handle.
            if (ownedKafkaHandle == null) { return; }

            if (disposing)
            {
                // Unpin partitioner functions
                foreach (var ph in this.partitionerHandles)
                {
                    ph.Free();
                }

                if (!this.manualPoll)
                {
                    callbackCts.Cancel();
                    try
                    {
                        // Note: It's necessary to wait on callbackTask before disposing kafkaHandle
                        // since the poll loop makes use of this.
                        callbackTask.Wait();
                    }
                    catch (AggregateException e)
                    {
                        if (e.InnerException.GetType() != typeof(TaskCanceledException))
                        {
                            throw e.InnerException;
                        }
                    }
                    finally
                    {
                        callbackCts.Dispose();
                    }
                }

                // calls to rd_kafka_destroy may result in callbacks
                // as a side-effect. however the callbacks this class
                // registers with librdkafka ensure that any registered
                // events are not called if kafkaHandle has been closed.
                // this avoids deadlocks in common scenarios.
                ownedKafkaHandle.Dispose();
            }
        }


        /// <inheritdoc/>
        public string Name
            => (ownedKafkaHandle ?? borrowedHandle?.LibrdkafkaHandle)?.Name ?? nameDuringConstruction;


        /// <inheritdoc/>
        public int AddBrokers(string brokers)
            => KafkaHandle.AddBrokers(brokers);

        /// <inheritdoc/>
        public void SetSaslCredentials(string username, string password)
            => KafkaHandle.SetSaslCredentials(username, password);


        /// <inheritdoc/>
        public Handle Handle 
        {
            get
            {
                if (this.ownedKafkaHandle != null)
                {
                    return new Handle { Owner = this, LibrdkafkaHandle = ownedKafkaHandle, Config = clientConfig };
                }

                return borrowedHandle;
            }
        }

        private void InitializeSerializers(
            ISerializer<TKey> keySerializer,
            ISerializer<TValue> valueSerializer,
            IAsyncSerializer<TKey> asyncKeySerializer,
            IAsyncSerializer<TValue> asyncValueSerializer,
            ISerializerBuilder<TKey> keySerializerBuilder = null,
            ISerializerBuilder<TValue> valueSerializerBuilder = null,
            IAsyncSerializerBuilder<TKey> asyncKeySerializerBuilder = null,
            IAsyncSerializerBuilder<TValue> asyncValueSerializerBuilder = null,
            IEnumerable<KeyValuePair<string, string>> config = null)
        {
            try
            {
                // setup key serializer. A serializer constructed from a builder is
                // owned by this producer, and is disposed along with it.
                if (keySerializerBuilder != null)
                {
                    this.keySerializer = keySerializerBuilder.Build(config, true);
                    this.ownsKeySerializer = true;
                }
                else if (asyncKeySerializerBuilder != null)
                {
                    this.asyncKeySerializer = asyncKeySerializerBuilder.Build(config, true);
                    this.ownsKeySerializer = true;
                }
                else if (keySerializer == null && asyncKeySerializer == null)
                {
                    if (!defaultSerializers.TryGetValue(typeof(TKey), out object serializer))
                    {
                        throw new ArgumentNullException(
                            $"Key serializer not specified and there is no default serializer defined for type {typeof(TKey).Name}.");
                    }
                    this.keySerializer = (ISerializer<TKey>)serializer;
                }
                else if (keySerializer == null)
                {
                    this.asyncKeySerializer = asyncKeySerializer;
                }
                else if (asyncKeySerializer == null)
                {
                    this.keySerializer = keySerializer;
                }
                else
                {
                    throw new InvalidOperationException("FATAL: Both async and sync key serializers were set.");
                }

                // setup value serializer.
                if (valueSerializerBuilder != null)
                {
                    this.valueSerializer = valueSerializerBuilder.Build(config, false);
                    this.ownsValueSerializer = true;
                }
                else if (asyncValueSerializerBuilder != null)
                {
                    this.asyncValueSerializer = asyncValueSerializerBuilder.Build(config, false);
                    this.ownsValueSerializer = true;
                }
                else if (valueSerializer == null && asyncValueSerializer == null)
                {
                    if (!defaultSerializers.TryGetValue(typeof(TValue), out object serializer))
                    {
                        throw new ArgumentNullException(
                            $"Value serializer not specified and there is no default serializer defined for type {typeof(TValue).Name}.");
                    }
                    this.valueSerializer = (ISerializer<TValue>)serializer;
                }
                else if (valueSerializer == null)
                {
                    this.asyncValueSerializer = asyncValueSerializer;
                }
                else if (asyncValueSerializer == null)
                {
                    this.valueSerializer = valueSerializer;
                }
                else
                {
                    throw new InvalidOperationException("FATAL: Both async and sync value serializers were set.");
                }
            }
            catch
            {
                // A constructor that throws never reaches Dispose, so release any
                // serializer already built here before the failure.
                DisposeOwnedSerializers();
                throw;
            }
        }

        /// <summary>
        ///     Hand any serializer that makes use of the id of the Kafka cluster this
        ///     producer is connected to a resolver for it.
        ///
        ///     The id is resolved lazily, when the serializer needs it, so that
        ///     construction never waits on a broker - which it could not reach
        ///     anyway when, for instance, the OAUTHBEARER token refresh callback is
        ///     served by a poll loop that only starts after construction. The
        ///     resolver never blocks the serializing thread, and concurrent
        ///     resolutions - from both serializers, and from any dependent producer
        ///     sharing the handle - share a single call into librdkafka.
        /// </summary>
        private void PropagateClusterId()
        {
            Func<Task<string>> clusterIdResolver = () => KafkaHandle.ClusterIdAsync(ClusterIdTimeoutMs);

            if (keySerializer != null) { keySerializer.SetClusterIdResolver(clusterIdResolver); }
            else { asyncKeySerializer.SetClusterIdResolver(clusterIdResolver); }

            if (valueSerializer != null) { valueSerializer.SetClusterIdResolver(clusterIdResolver); }
            else { asyncValueSerializer.SetClusterIdResolver(clusterIdResolver); }
        }

        /// <summary>
        ///     Dispose the serializers this producer constructed from a builder.
        ///     Serializers supplied by the application are left alone.
        /// </summary>
        private void DisposeOwnedSerializers()
        {
            if (ownsKeySerializer)
            {
                ownsKeySerializer = false;
                if (keySerializer != null) { keySerializer.DisposeOwnedResources(); }
                else if (asyncKeySerializer != null) { asyncKeySerializer.DisposeOwnedResources(); }
            }

            if (ownsValueSerializer)
            {
                ownsValueSerializer = false;
                if (valueSerializer != null) { valueSerializer.DisposeOwnedResources(); }
                else if (asyncValueSerializer != null) { asyncValueSerializer.DisposeOwnedResources(); }
            }
        }

        internal Producer(DependentProducerBuilder<TKey, TValue> builder)
        {
            this.borrowedHandle = builder.Handle;

            if (!borrowedHandle.Owner.GetType().Name.Contains("Producer")) // much simpler than checking actual types.
            {
                throw new Exception("A Producer instance may only be constructed using the handle of another Producer instance.");
            }

            // A dependent producer has no configuration of its own; its serializer
            // builders receive the configuration of the producer owning the handle.
            InitializeSerializers(
                builder.KeySerializer, builder.ValueSerializer,
                builder.AsyncKeySerializer, builder.AsyncValueSerializer,
                builder.KeySerializerBuilder, builder.ValueSerializerBuilder,
                builder.AsyncKeySerializerBuilder, builder.AsyncValueSerializerBuilder,
                borrowedHandle.Config);

            try
            {
                PropagateClusterId();
            }
            catch
            {
                // A constructor that throws never reaches Dispose, so release the
                // serializers this producer owns.
                DisposeOwnedSerializers();
                throw;
            }
        }

        internal Producer(ProducerBuilder<TKey, TValue> builder)
        {
            var baseConfig = builder.ConstructBaseConfig(this);
            this.clientConfig = builder.Config;
            var partitioners = baseConfig.partitioners;
            var defaultPartitioner = baseConfig.defaultPartitioner;

            // TODO: Make Tasks auto complete when EnableDeliveryReportsPropertyName is set to false.
            // TODO: Hijack the "delivery.report.only.error" configuration parameter and add functionality to enforce that Tasks 
            //       that never complete are never created when this is set to true.

            this.statisticsHandler = baseConfig.statisticsHandler;
            this.logHandler = baseConfig.logHandler;
            this.errorHandler = baseConfig.errorHandler;
            this.oAuthBearerTokenRefreshHandler =
                baseConfig.oAuthBearerTokenRefreshHandler == default(Action<string>)
                    ? SaslOauthbearerConfigHelper.ResolveAutoWiredHandler(
                        this, Confluent.Kafka.Config.Snapshot(baseConfig.config))
                    : baseConfig.oAuthBearerTokenRefreshHandler;

            var config = Confluent.Kafka.Config.ExtractCancellationDelayMaxMs(baseConfig.config, out this.cancellationDelayMaxMs);

            this.DeliveryReportCallback = DeliveryReportCallbackImpl;

            Librdkafka.Initialize(null);

            var modifiedConfig = Library.NameAndVersionConfig
                .Concat(config
                    .Where(prop =>
                        prop.Key != ConfigPropertyNames.Producer.EnableBackgroundPoll &&
                        prop.Key != ConfigPropertyNames.Producer.EnableDeliveryReports &&
                        prop.Key != ConfigPropertyNames.Producer.DeliveryReportFields))
                .ToList();

            if (modifiedConfig.Where(obj => obj.Key == "delivery.report.only.error").Count() > 0)
            {
                // A managed object is kept alive over the duration of the produce request. If there is no
                // delivery report generated, there will be a memory leak. We could possibly support this 
                // property by keeping track of delivery reports in managed code, but this seems like 
                // more trouble than it's worth.
                throw new ArgumentException("The 'delivery.report.only.error' property is not supported by this client");
            }

            var enableBackgroundPollObj = config.FirstOrDefault(prop => prop.Key == ConfigPropertyNames.Producer.EnableBackgroundPoll).Value;
            if (enableBackgroundPollObj != null)
            {
                this.manualPoll = !bool.Parse(enableBackgroundPollObj);
            }

            var enableDeliveryReportsObj = config.FirstOrDefault(prop => prop.Key == ConfigPropertyNames.Producer.EnableDeliveryReports).Value;
            if (enableDeliveryReportsObj != null)
            {
                this.enableDeliveryReports = bool.Parse(enableDeliveryReportsObj);
            }

            var deliveryReportEnabledFieldsObj = config.FirstOrDefault(prop => prop.Key == ConfigPropertyNames.Producer.DeliveryReportFields).Value;
            if (deliveryReportEnabledFieldsObj != null)
            {
                var fields = deliveryReportEnabledFieldsObj.Replace(" ", "");
                if (fields != "all")
                {
                    this.enableDeliveryReportKey = false;
                    this.enableDeliveryReportValue = false;
                    this.enableDeliveryReportHeaders = false;
                    this.enableDeliveryReportTimestamp = false;
                    this.enableDeliveryReportPersistedStatus = false;
                    if (fields != "none")
                    {
                        var parts = fields.Split(',');
                        foreach (var part in parts)
                        {
                            switch (part)
                            {
                                case "key": this.enableDeliveryReportKey = true; break;
                                case "value": this.enableDeliveryReportValue = true; break;
                                case "timestamp": this.enableDeliveryReportTimestamp = true; break;
                                case "headers": this.enableDeliveryReportHeaders = true; break;
                                case "status": this.enableDeliveryReportPersistedStatus = true; break;
                                default: throw new ArgumentException(
                                    $"Unknown delivery report field name '{part}' in config value '{ConfigPropertyNames.Producer.DeliveryReportFields}'.");
                            }
                        }
                    }
                }
            }

            // Serializers are constructed before any native resource is
            // allocated, so that a throwing builder leaks nothing: neither the
            // librdkafka config below, whose ownership only transfers to
            // rd_kafka_new, nor the GCHandle pinning a custom partitioner.
            InitializeSerializers(
                builder.KeySerializer, builder.ValueSerializer,
                builder.AsyncKeySerializer, builder.AsyncValueSerializer,
                builder.KeySerializerBuilder, builder.ValueSerializerBuilder,
                builder.AsyncKeySerializerBuilder, builder.AsyncValueSerializerBuilder,
                builder.Config);

            var configHandle = SafeConfigHandle.Create();
            IntPtr configPtr = configHandle.DangerousGetHandle();

            modifiedConfig.ForEach((kvp) =>
                {
                    if (kvp.Value == null) { throw new ArgumentNullException($"'{kvp.Key}' configuration parameter must not be null."); }
                    configHandle.Set(kvp.Key, kvp.Value);
                });

            if (enableDeliveryReports)
            {
                Librdkafka.conf_set_dr_msg_cb(configPtr, DeliveryReportCallback);
            }

            // Explicitly keep references to delegates so they are not reclaimed by the GC.
            errorCallbackDelegate = ErrorCallback;
            logCallbackDelegate = LogCallback;
            statisticsCallbackDelegate = StatisticsCallback;
            oAuthBearerTokenRefreshCallbackDelegate = OAuthBearerTokenRefreshCallback;

            if (errorHandler != null)
            {
                Librdkafka.conf_set_error_cb(configPtr, errorCallbackDelegate);
            }
            if (logHandler != null)
            {
                Librdkafka.conf_set_log_cb(configPtr, logCallbackDelegate);
            }
            if (statisticsHandler != null)
            {
                Librdkafka.conf_set_stats_cb(configPtr, statisticsCallbackDelegate);
            }
            if (oAuthBearerTokenRefreshHandler != null)
            {
                Librdkafka.conf_set_oauthbearer_token_refresh_cb(configPtr, oAuthBearerTokenRefreshCallbackDelegate);
            }

            Action<SafeTopicConfigHandle, PartitionerDelegate> addPartitionerToTopicConfig = (topicConfigHandle, partitioner) =>
            {
                Librdkafka.PartitionerDelegate librdkafkaPartitioner = (IntPtr rkt, IntPtr keydata, UIntPtr keylen, int partition_cnt, IntPtr rkt_opaque, IntPtr msg_opaque) =>
                    {
                        unsafe
                        {
                            var topicNamePtr = Librdkafka.topic_name(rkt);
                            var topic = Util.Marshal.PtrToStringUTF8(topicNamePtr);
                            var keyIsNull = keydata == IntPtr.Zero;
                            var keyBytes = keyIsNull
                                ? ReadOnlySpan<byte>.Empty
                                : new ReadOnlySpan<byte>(keydata.ToPointer(), (int)keylen);
                            return partitioner(topic, partition_cnt, keyBytes, keyIsNull);
                        }
                    };
                this.partitionerHandles.Add(GCHandle.Alloc(librdkafkaPartitioner));
                Librdkafka.topic_conf_set_partitioner_cb(topicConfigHandle.DangerousGetHandle(), librdkafkaPartitioner);
            };

            // Configure the default custom partitioner.
            if (defaultPartitioner != null)
            {
                // The default topic config may have been modified by topic-level
                // configuraton parameters passed down from the top level config.
                // If that's the case, duplicate the default topic config to avoid
                // colobbering any already configured values.
                var defaultTopicConfigHandle = configHandle.GetDefaultTopicConfig();
                SafeTopicConfigHandle topicConfigHandle =
                    defaultTopicConfigHandle.DangerousGetHandle() != IntPtr.Zero
                        ? defaultTopicConfigHandle.Duplicate()
                        : SafeTopicConfigHandle.Create();
                addPartitionerToTopicConfig(topicConfigHandle, defaultPartitioner);
                Librdkafka.conf_set_default_topic_conf(configPtr, topicConfigHandle.DangerousGetHandle());
            }

            try
            {
                this.ownedKafkaHandle = SafeKafkaHandle.Create(RdKafkaType.Producer, configPtr, this);
                configHandle.SetHandleAsInvalid();  // ownership was transferred.

                // Only the handle is needed for this, so it runs before the poll
                // task starts: everything in this block that can throw does so
                // while no background thread is using the handle yet.
                PropagateClusterId();

                // Per-topic partitioners.
                foreach (var partitioner in partitioners)
                {
                    var topicConfigHandle = this.ownedKafkaHandle.DuplicateDefaultTopicConfig();
                    addPartitionerToTopicConfig(topicConfigHandle, partitioner.Value);
                    this.ownedKafkaHandle.newTopic(partitioner.Key, topicConfigHandle.DangerousGetHandle());
                }

                if (!manualPoll)
                {
                    callbackCts = new CancellationTokenSource();
                    callbackTask = StartPollTask(callbackCts.Token);
                }
            }
            catch
            {
                // A constructor that throws never reaches Dispose, so release the
                // serializers this producer owns and the handle, if it was created.
                DisposeOwnedSerializers();
                this.ownedKafkaHandle?.Dispose();

                // Unpinned only once the handle is gone: librdkafka may invoke a
                // partitioner until rd_kafka_destroy returns.
                foreach (var ph in this.partitionerHandles)
                {
                    ph.Free();
                }
                this.partitionerHandles.Clear();
                throw;
            }
        }


        /// <inheritdoc/>
        public async Task<DeliveryResult<TKey, TValue>> ProduceAsync(
            TopicPartition topicPartition,
            Message<TKey, TValue> message,
            CancellationToken cancellationToken)
        {
            Headers headers = message.Headers ?? new Headers();

            byte[] keyBytes;
            try
            {
                keyBytes = (keySerializer != null)
                    ? keySerializer.Serialize(message.Key, new SerializationContext(MessageComponentType.Key, topicPartition.Topic, headers))
                    : await asyncKeySerializer.SerializeAsync(message.Key, new SerializationContext(MessageComponentType.Key, topicPartition.Topic, headers)).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                throw new ProduceException<TKey, TValue>(
                    new Error(ErrorCode.Local_KeySerialization),
                    new DeliveryResult<TKey, TValue>
                    {
                        Message = message,
                        TopicPartitionOffset = new TopicPartitionOffset(topicPartition, Offset.Unset)
                    },
                    ex);
            }

            byte[] valBytes;
            try
            {
                valBytes = (valueSerializer != null)
                    ? valueSerializer.Serialize(message.Value, new SerializationContext(MessageComponentType.Value, topicPartition.Topic, headers))
                    : await asyncValueSerializer.SerializeAsync(message.Value, new SerializationContext(MessageComponentType.Value, topicPartition.Topic, headers)).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                throw new ProduceException<TKey, TValue>(
                    new Error(ErrorCode.Local_ValueSerialization),
                    new DeliveryResult<TKey, TValue>
                    {
                        Message = message,
                        TopicPartitionOffset = new TopicPartitionOffset(topicPartition, Offset.Unset)
                    },
                    ex);
            }

            try
            {
                if (enableDeliveryReports)
                {
                    var handler = new TypedTaskDeliveryHandlerShim(
                        topicPartition.Topic,
                        enableDeliveryReportKey ? message.Key : default(TKey),
                        enableDeliveryReportValue ? message.Value : default(TValue));

                    if (cancellationToken.CanBeCanceled)
                    {
                        handler.CancellationTokenRegistration
                            = cancellationToken.Register(() => handler.TrySetCanceled());
                    }

                    ProduceImpl(
                        topicPartition.Topic,
                        valBytes, 0, valBytes == null ? 0 : valBytes.Length,
                        keyBytes, 0, keyBytes == null ? 0 : keyBytes.Length,
                        message.Timestamp, topicPartition.Partition, headers.BackingList,
                        handler);

                    return await handler.Task.ConfigureAwait(false);
                }
                else
                {
                    ProduceImpl(
                        topicPartition.Topic, 
                        valBytes, 0, valBytes == null ? 0 : valBytes.Length, 
                        keyBytes, 0, keyBytes == null ? 0 : keyBytes.Length, 
                        message.Timestamp, topicPartition.Partition, headers.BackingList, 
                        null);

                    var result = new DeliveryResult<TKey, TValue>
                    {
                        TopicPartitionOffset = new TopicPartitionOffset(topicPartition, Offset.Unset),
                        Message = message
                    };

                    return result;
                }
            }
            catch (KafkaException ex)
            {
                throw new ProduceException<TKey, TValue>(
                    ex.Error,
                    new DeliveryResult<TKey, TValue>
                    {
                        Message = message,
                        TopicPartitionOffset = new TopicPartitionOffset(topicPartition, Offset.Unset)
                    });
            }
        }


        /// <inheritdoc/>
        public Task<DeliveryResult<TKey, TValue>> ProduceAsync(
            string topic,
            Message<TKey, TValue> message,
            CancellationToken cancellationToken)
            => ProduceAsync(new TopicPartition(topic, Partition.Any), message, cancellationToken);


        /// <inheritdoc/>
        public void Produce(
            string topic,
            Message<TKey, TValue> message,
            Action<DeliveryReport<TKey, TValue>> deliveryHandler = null
        )
            => Produce(new TopicPartition(topic, Partition.Any), message, deliveryHandler);


        /// <inheritdoc/>
        public void Produce(
            TopicPartition topicPartition,
            Message<TKey, TValue> message,
            Action<DeliveryReport<TKey, TValue>> deliveryHandler = null)
        {
            if (deliveryHandler != null && !enableDeliveryReports)
            {
                throw new InvalidOperationException("A delivery handler was specified, but delivery reports are disabled.");
            }

            Headers headers = message.Headers ?? new Headers();

            byte[] keyBytes;
            try
            {
                keyBytes = (keySerializer != null)
                    ? keySerializer.Serialize(message.Key, new SerializationContext(MessageComponentType.Key, topicPartition.Topic, headers))
                    : throw new InvalidOperationException("Produce called with an IAsyncSerializer key serializer configured but an ISerializer is required.");
            }
            catch (Exception ex)
            {
                throw new ProduceException<TKey, TValue>(
                    new Error(ErrorCode.Local_KeySerialization, ex.ToString()),
                    new DeliveryResult<TKey, TValue>
                    {
                        Message = message,
                        TopicPartitionOffset = new TopicPartitionOffset(topicPartition, Offset.Unset),
                    },
                    ex);
            }

            byte[] valBytes;
            try
            {
                valBytes = (valueSerializer != null)
                    ? valueSerializer.Serialize(message.Value, new SerializationContext(MessageComponentType.Value, topicPartition.Topic, headers))
                    : throw new InvalidOperationException("Produce called with an IAsyncSerializer value serializer configured but an ISerializer is required.");
            }
            catch (Exception ex)
            {
                throw new ProduceException<TKey, TValue>(
                    new Error(ErrorCode.Local_ValueSerialization, ex.ToString()),
                    new DeliveryResult<TKey, TValue>
                    {
                        Message = message,
                        TopicPartitionOffset = new TopicPartitionOffset(topicPartition, Offset.Unset),
                    },
                    ex);
            }

            try
            {
                ProduceImpl(
                    topicPartition.Topic,
                    valBytes, 0, valBytes == null ? 0 : valBytes.Length,
                    keyBytes, 0, keyBytes == null ? 0 : keyBytes.Length,
                    message.Timestamp, topicPartition.Partition,
                    headers.BackingList,
                    deliveryHandler == null
                        ? null
                        : new TypedDeliveryHandlerShim_Action(
                            topicPartition.Topic,
                            enableDeliveryReportKey ? message.Key : default(TKey),
                            enableDeliveryReportValue ? message.Value : default(TValue),
                            deliveryHandler));
            }
            catch (KafkaException ex)
            {
                throw new ProduceException<TKey, TValue>(
                    ex.Error,
                    new DeliveryReport<TKey, TValue>
                        {
                            Message = message,
                            TopicPartitionOffset = new TopicPartitionOffset(topicPartition, Offset.Unset)
                        });
            }
        }

        private class TypedTaskDeliveryHandlerShim : TaskCompletionSource<DeliveryResult<TKey, TValue>>, IDeliveryHandler
        {
            public TypedTaskDeliveryHandlerShim(string topic, TKey key, TValue val)
                : base(TaskCreationOptions.RunContinuationsAsynchronously)
            {
                Topic = topic;
                Key = key;
                Value = val;
            }

            public CancellationTokenRegistration CancellationTokenRegistration;

            public string Topic;

            public TKey Key;

            public TValue Value;

            public void HandleDeliveryReport(DeliveryReport<Null, Null> deliveryReport)
            {
                CancellationTokenRegistration.Dispose();

                if (deliveryReport == null)
                {
                    TrySetResult(null);
                    return;
                }

                var dr = new DeliveryResult<TKey, TValue>
                {
                    TopicPartitionOffset = deliveryReport.TopicPartitionOffset,
                    Status = deliveryReport.Status,
                    Message = new Message<TKey, TValue>
                    {
                        Key = Key,
                        Value = Value,
                        Timestamp = deliveryReport.Message.Timestamp,
                        Headers = deliveryReport.Message.Headers
                    }
                };
                // topic is cached in this object, not set in the deliveryReport to avoid the 
                // cost of marshalling it.
                dr.Topic = Topic;

                if (deliveryReport.Error.IsError)
                {
                    TrySetException(new ProduceException<TKey, TValue>(deliveryReport.Error, dr));
                }
                else
                {
                    TrySetResult(dr);
                }
            }
        }

        private class TypedDeliveryHandlerShim_Action : IDeliveryHandler
        {
            public TypedDeliveryHandlerShim_Action(string topic, TKey key, TValue val, Action<DeliveryReport<TKey, TValue>> handler)
            {
                Topic = topic;
                Key = key;
                Value = val;
                Handler = handler;
            }

            public string Topic;

            public TKey Key;

            public TValue Value;

            public Action<DeliveryReport<TKey, TValue>> Handler;

            public void HandleDeliveryReport(DeliveryReport<Null, Null> deliveryReport)
            {
                if (deliveryReport == null)
                {
                    return;
                }

                var dr = new DeliveryReport<TKey, TValue>
                {
                    TopicPartitionOffsetError = deliveryReport.TopicPartitionOffsetError,
                    Status = deliveryReport.Status,
                    Message = new Message<TKey, TValue> 
                    {
                        Key = Key,
                        Value = Value,
                        Timestamp = deliveryReport.Message == null 
                            ? new Timestamp(0, TimestampType.NotAvailable) 
                            : deliveryReport.Message.Timestamp,
                        Headers = deliveryReport.Message?.Headers
                    }
                };
                // topic is cached in this object, not set in the deliveryReport to avoid the 
                // cost of marshalling it.
                dr.Topic = Topic;

                if (Handler != null)
                {
                    Handler(dr);
                }
            }
        }

        private class RawDeliveryHandlerShim : IDeliveryHandler
        {
            public RawDeliveryHandlerShim(string topic, Action<DeliveryReport<Null, Null>> handler)
            {
                Topic = topic;
                Handler = handler;
            }

            public string Topic;

            public Action<DeliveryReport<Null, Null>> Handler;

            public void HandleDeliveryReport(DeliveryReport<Null, Null> deliveryReport)
            {
                if (deliveryReport == null)
                {
                    return;
                }

                deliveryReport.Topic = Topic;

                if (Handler != null)
                {
                    Handler(deliveryReport);
                }
            }
        }

        internal void Produce(
            string topic,
            ReadOnlySpan<byte> key,
            ReadOnlySpan<byte> value,
            Action<DeliveryReport<Null, Null>> deliveryHandler = null)
            => Produce(
                new TopicPartition(topic, Partition.Any),
                key, value, Timestamp.Default, null, deliveryHandler);

        internal void Produce(
            TopicPartition topicPartition,
            ReadOnlySpan<byte> key,
            ReadOnlySpan<byte> value,
            Timestamp timestamp,
            Headers headers,
            Action<DeliveryReport<Null, Null>> deliveryHandler = null)
        {
            if (deliveryHandler != null && !enableDeliveryReports)
            {
                throw new InvalidOperationException("A delivery handler was specified, but delivery reports are disabled.");
            }

            try
            {
                ProduceImpl(
                    topicPartition.Topic,
                    value,
                    key,
                    timestamp, topicPartition.Partition,
                    headers?.BackingList,
                    deliveryHandler == null
                        ? null
                        : new RawDeliveryHandlerShim(topicPartition.Topic, deliveryHandler));
            }
            catch (KafkaException ex)
            {
                throw new ProduceException<Null, Null>(
                    ex.Error,
                    new DeliveryReport<Null, Null>
                    {
                        TopicPartitionOffset = new TopicPartitionOffset(topicPartition, Offset.Unset)
                    });
            }
        }

        /// <inheritdoc/>
        public void InitTransactions(TimeSpan timeout)
            => KafkaHandle.InitTransactions(timeout.TotalMillisecondsAsInt());

        /// <inheritdoc/>
        public void BeginTransaction()
            => KafkaHandle.BeginTransaction();

        /// <inheritdoc/>
        public void CommitTransaction(TimeSpan timeout)
            => KafkaHandle.CommitTransaction(timeout.TotalMillisecondsAsInt());
        
        /// <inheritdoc/>
        public void CommitTransaction()
            => KafkaHandle.CommitTransaction(-1);

        /// <inheritdoc/>
        public void AbortTransaction(TimeSpan timeout)
            => KafkaHandle.AbortTransaction(timeout.TotalMillisecondsAsInt());

        /// <inheritdoc/>
        public void AbortTransaction()
            => KafkaHandle.AbortTransaction(-1);

        /// <inheritdoc/>
        public void SendOffsetsToTransaction(IEnumerable<TopicPartitionOffset> offsets, IConsumerGroupMetadata groupMetadata, TimeSpan timeout)
            => KafkaHandle.SendOffsetsToTransaction(offsets, groupMetadata, timeout.TotalMillisecondsAsInt());
    }
}
