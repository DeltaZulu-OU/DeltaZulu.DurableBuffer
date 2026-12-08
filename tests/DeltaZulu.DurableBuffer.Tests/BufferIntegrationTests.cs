using System.Text;
using DeltaZulu.DurableBuffer.Abstractions;
using DeltaZulu.DurableBuffer.Chunks;
using DeltaZulu.DurableBuffer.Configuration;
using DeltaZulu.DurableBuffer.Metrics;
using DeltaZulu.DurableBuffer.Storage;

namespace DeltaZulu.DurableBuffer.Tests;

[TestClass]
public sealed class BufferIntegrationTests
{
    private string _storagePath = null!;

    [TestInitialize]
    public void Setup() => _storagePath = Path.Combine(Path.GetTempPath(), $"dz_integ_{Guid.NewGuid():N}");

    [TestCleanup]
    public void Cleanup()
    {
        try { Directory.Delete(_storagePath, true); }
        catch { }
    }

    private sealed class CompletingConsumer
    {
        public int ConsumedCount;
        public List<StoredChunk> ConsumedChunks { get; } = [];

        public async Task RunAsync(IDurableBufferReader reader, CancellationToken cancellationToken)
        {
            await foreach (var chunk in reader.SealedChunks.ReadAllAsync(cancellationToken))
            {
                Interlocked.Increment(ref ConsumedCount);
                lock (ConsumedChunks)
                {
                    ConsumedChunks.Add(chunk);
                }

                await reader.CompleteAsync(chunk, cancellationToken);
            }
        }
    }

    private sealed class DeadLetteringConsumer
    {
        public async Task RunAsync(IDurableBufferReader reader, CancellationToken cancellationToken)
        {
            await foreach (var chunk in reader.SealedChunks.ReadAllAsync(cancellationToken))
            {
                await reader.DeadLetterAsync(chunk, "simulated failure", cancellationToken);
            }
        }
    }

    [TestMethod]
    public async Task WriteAndConsume_EndToEnd()
    {
        var consumer = new CompletingConsumer();
        var options = new DurableBufferOptions {
            StoragePath = _storagePath,
            MaxChunkRecords = 2,
            MaxChunkBytes = 4096,
            MaxChunkAge = TimeSpan.FromSeconds(30)
        };

        await using var host = new DurableBufferHost<string>(options, new JsonRecordSerializer<string>());
        var consumerTask = Task.Run(() => consumer.RunAsync(host.Reader, TestContext.CancellationToken));
        await host.StartAsync(TestContext.CancellationToken);

        var r1 = await host.Writer.WriteAsync("record1", TestContext.CancellationToken);
        var r2 = await host.Writer.WriteAsync("record2", TestContext.CancellationToken);

        Assert.AreEqual(BufferWriteStatus.Accepted, r1.Status);
        Assert.AreEqual(BufferWriteStatus.Accepted, r2.Status);

        await host.StopAsync(TestContext.CancellationToken);
        await consumerTask.WaitAsync(TimeSpan.FromSeconds(10), TestContext.CancellationToken);

        Assert.IsGreaterThanOrEqualTo(1, consumer.ConsumedCount);
        Assert.AreEqual(0, Directory.Exists(Path.Combine(_storagePath, "sealed"))
            ? Directory.EnumerateFiles(Path.Combine(_storagePath, "sealed"), "*.chunk").Count()
            : 0);
    }

    [TestMethod]
    public async Task Write_FlushOnStop_DeliversPendingChunk()
    {
        var consumer = new CompletingConsumer();
        var options = new DurableBufferOptions {
            StoragePath = _storagePath,
            MaxChunkRecords = 100,
            MaxChunkBytes = 1024 * 1024,
            MaxChunkAge = TimeSpan.FromMinutes(5)
        };

        await using var host = new DurableBufferHost<string>(options, new JsonRecordSerializer<string>());
        var consumerTask = Task.Run(() => consumer.RunAsync(host.Reader, TestContext.CancellationToken));
        await host.StartAsync(TestContext.CancellationToken);

        await host.Writer.WriteAsync("pending1", TestContext.CancellationToken);
        await host.Writer.WriteAsync("pending2", TestContext.CancellationToken);

        await host.StopAsync(TestContext.CancellationToken);
        await consumerTask.WaitAsync(TimeSpan.FromSeconds(10), TestContext.CancellationToken);

        Assert.IsGreaterThanOrEqualTo(1, consumer.ConsumedCount);
    }

    [TestMethod]
    public async Task GetSnapshot_ReflectsState()
    {
        var options = new DurableBufferOptions {
            StoragePath = _storagePath,
            MaxChunkRecords = 100,
            MaxChunkBytes = 1024 * 1024,
            MaxChunkAge = TimeSpan.FromMinutes(5)
        };

        await using var host = new DurableBufferHost<string>(options, new JsonRecordSerializer<string>());
        await host.StartAsync(TestContext.CancellationToken);

        await host.Writer.WriteAsync("test", TestContext.CancellationToken);
        var snapshot = host.Writer.GetSnapshot();

        Assert.IsGreaterThanOrEqualTo(1, snapshot.RecordsAcceptedTotal);
        Assert.IsGreaterThan(0, snapshot.OpenChunkBytes);

        await host.StopAsync(TestContext.CancellationToken);
    }

    [TestMethod]
    public async Task Events_ReceivesStartAndStopEvents()
    {
        var options = new DurableBufferOptions {
            StoragePath = _storagePath,
            MaxChunkRecords = 100,
            MaxChunkBytes = 1024 * 1024,
            MaxChunkAge = TimeSpan.FromMinutes(5)
        };

        var events = new List<BufferEvent>();

        await using var host = new DurableBufferHost<string>(options, new JsonRecordSerializer<string>());
        host.Events.Subscribe(new EventCollector(events));

        await host.StartAsync(TestContext.CancellationToken);
        await host.StopAsync(TestContext.CancellationToken);

        Assert.IsTrue(SpinWait.SpinUntil(
            () => events.Any(e => e.EventType == BufferEventType.BufferStarted),
            TimeSpan.FromSeconds(2)));
        Assert.IsTrue(SpinWait.SpinUntil(
            () => events.Any(e => e.EventType == BufferEventType.BufferStopped),
            TimeSpan.FromSeconds(2)));
        Assert.Contains(e => e.EventType == BufferEventType.BufferStarted, events);
        Assert.Contains(e => e.EventType == BufferEventType.BufferStopped, events);
    }

    [TestMethod]
    public async Task Write_InFlightSerializationCannotAppendAfterStop()
    {
        using var entered = new ManualResetEventSlim(false);
        using var release = new ManualResetEventSlim(false);
        var options = new DurableBufferOptions {
            StoragePath = _storagePath,
            MaxChunkRecords = 100,
            MaxChunkAge = TimeSpan.FromMinutes(5)
        };
        await using var host = new DurableBufferHost<string>(options, new GatedSerializer(entered, release));
        await host.StartAsync(TestContext.CancellationToken);

        var write = Task.Run(async () => await host.Writer.WriteAsync("late", TestContext.CancellationToken));
        BufferWriteResult result;
        try
        {
            Assert.IsTrue(entered.Wait(TimeSpan.FromSeconds(10), TestContext.CancellationToken));
            await host.StopAsync(TestContext.CancellationToken);
        }
        finally
        {
            release.Set();
            result = await write.WaitAsync(TimeSpan.FromSeconds(10), TestContext.CancellationToken);
        }

        Assert.AreEqual(BufferWriteStatus.RejectedStopping, result.Status,
            "A record that has not entered the append boundary before shutdown must not be accepted after the final flush.");
        var snapshot = host.Writer.GetSnapshot();
        Assert.AreEqual(0L, snapshot.RecordsAcceptedTotal);
        Assert.AreEqual(1L, snapshot.RecordsRejectedTotal);
    }

    private sealed class GatedSerializer(ManualResetEventSlim entered, ManualResetEventSlim release) : IRecordSerializer<string>
    {
        public ReadOnlyMemory<byte> Serialize(string record)
        {
            entered.Set();
            if (!release.Wait(TimeSpan.FromSeconds(20)))
                throw new TimeoutException("Test did not release serializer.");
            return Encoding.UTF8.GetBytes(record);
        }
    }

    [TestMethod]
    public async Task Stop_ReleasesAllWritersBlockedOnBackpressure()
    {
        var options = new DurableBufferOptions {
            StoragePath = _storagePath,
            MaxDiskBytes = 1,
            MaxChunkRecords = 1,
            MaxChunkAge = TimeSpan.FromMinutes(5),
            FullPolicy = BufferFullPolicy.Block
        };
        await using var host = new DurableBufferHost<string>(options, new JsonRecordSerializer<string>());
        using var writers = CancellationTokenSource.CreateLinkedTokenSource(TestContext.CancellationToken);
        await host.StartAsync(TestContext.CancellationToken);
        var first = await host.Writer.WriteAsync("already accepted", TestContext.CancellationToken);
        Assert.IsTrue(first.IsAccepted);

        // No consumer releases the first sealed chunk. Both calls reach the
        // backpressure wait synchronously and cannot proceed until signalled.
        var second = host.Writer.WriteAsync("blocked one", writers.Token).AsTask();
        var third = host.Writer.WriteAsync("blocked two", writers.Token).AsTask();
        var pending = Task.WhenAll(second, third);
        try
        {
            Assert.IsFalse(second.IsCompleted);
            Assert.IsFalse(third.IsCompleted);
            await host.StopAsync(TestContext.CancellationToken);
            var results = await pending.WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);
            Assert.IsTrue(results.All(result => result.Status == BufferWriteStatus.RejectedStopping));
            var snapshot = host.Writer.GetSnapshot();
            Assert.AreEqual(1L, snapshot.RecordsAcceptedTotal);
            Assert.AreEqual(2L, snapshot.RecordsRejectedTotal);
        }
        finally
        {
            await writers.CancelAsync();
            try { await pending; }
            catch (OperationCanceledException) when (writers.IsCancellationRequested) { }
        }
    }

    [TestMethod]
    public async Task Write_RejectedStopping_AfterStop()
    {
        var options = new DurableBufferOptions {
            StoragePath = _storagePath,
            MaxChunkRecords = 100,
            MaxChunkBytes = 1024 * 1024,
            MaxChunkAge = TimeSpan.FromMinutes(5)
        };

        await using var host = new DurableBufferHost<string>(options, new JsonRecordSerializer<string>());
        await host.StartAsync(TestContext.CancellationToken);
        await host.StopAsync(TestContext.CancellationToken);

        var result = await host.Writer.WriteAsync("too-late", TestContext.CancellationToken);
        Assert.AreEqual(BufferWriteStatus.RejectedStopping, result.Status);
    }

    [TestMethod]
    public async Task Consumer_DeadLetter_MovesToDeadLetter()
    {
        var consumer = new DeadLetteringConsumer();
        var options = new DurableBufferOptions {
            StoragePath = _storagePath,
            MaxChunkRecords = 1,
            MaxChunkBytes = 4096,
            MaxChunkAge = TimeSpan.FromSeconds(30)
        };

        var events = new List<BufferEvent>();

        await using var host = new DurableBufferHost<string>(options, new JsonRecordSerializer<string>());
        host.Events.Subscribe(new EventCollector(events));

        var consumerTask = Task.Run(() => consumer.RunAsync(host.Reader, TestContext.CancellationToken));
        await host.StartAsync(TestContext.CancellationToken);
        await host.Writer.WriteAsync("doomed", TestContext.CancellationToken);
        await host.StopAsync(TestContext.CancellationToken);
        await consumerTask.WaitAsync(TimeSpan.FromSeconds(10), TestContext.CancellationToken);

        Assert.IsTrue(SpinWait.SpinUntil(
            () => events.Any(e => e.EventType == BufferEventType.BufferChunkDeadLettered),
            TimeSpan.FromSeconds(2)));
        Assert.Contains(e => e.EventType == BufferEventType.BufferChunkDeadLettered, events);
        var deadLetterDir = Path.Combine(_storagePath, "deadletter");
        Assert.IsTrue(Directory.Exists(deadLetterDir));
        Assert.IsNotEmpty(Directory.EnumerateFiles(deadLetterDir, "*.chunk"));
    }

    [TestMethod]
    public async Task Consumer_Release_RequeuesChunk()
    {
        var options = new DurableBufferOptions {
            StoragePath = _storagePath,
            MaxChunkRecords = 1,
            MaxChunkBytes = 4096,
            MaxChunkAge = TimeSpan.FromSeconds(30)
        };

        await using var host = new DurableBufferHost<string>(options, new JsonRecordSerializer<string>());
        await host.StartAsync(TestContext.CancellationToken);
        await host.Writer.WriteAsync("retry-me", TestContext.CancellationToken);
        await host.Writer.FlushAsync(TestContext.CancellationToken);

        var first = await host.Reader.SealedChunks.ReadAsync(TestContext.CancellationToken);
        await host.Reader.ReleaseAsync(first, TestContext.CancellationToken);

        var second = await host.Reader.SealedChunks.ReadAsync(TestContext.CancellationToken);
        Assert.AreEqual(first.Id, second.Id);

        await host.Reader.CompleteAsync(second, TestContext.CancellationToken);
        await host.StopAsync(TestContext.CancellationToken);
    }

    [TestMethod]
    public async Task RecordTooLarge_IsRejected()
    {
        var options = new DurableBufferOptions {
            StoragePath = _storagePath,
            MaxChunkRecords = 100,
            MaxChunkBytes = 200,
            MaxChunkAge = TimeSpan.FromMinutes(5)
        };

        await using var host = new DurableBufferHost<string>(options, new JsonRecordSerializer<string>());
        await host.StartAsync(TestContext.CancellationToken);

        var largeRecord = new string('x', 300);
        var result = await host.Writer.WriteAsync(largeRecord, TestContext.CancellationToken);

        Assert.AreEqual(BufferWriteStatus.RejectedRecordTooLarge, result.Status);

        await host.StopAsync(TestContext.CancellationToken);
    }

    [TestMethod]
    public async Task Write_DropOldestPolicy_WritesIncomingRecordAfterDroppingOldestChunk()
    {
        var options = new DurableBufferOptions {
            StoragePath = _storagePath,
            MaxDiskBytes = 1,
            MaxChunkRecords = 100,
            MaxChunkBytes = 4096,
            MaxChunkAge = TimeSpan.FromMinutes(5),
            FullPolicy = BufferFullPolicy.DropOldest
        };
        var store = new FileChunkStore(_storagePath);
        var metrics = new BufferMetricsCounter();
        var events = new BufferEventBroadcaster();
        var sealedChunks = new List<StoredChunk>();
        var catalog = new ChunkCatalog();
        var backpressure = new BackpressureController(options);

        var oldChunkId = ChunkId.NewChunkId();
        using (var builder = new ChunkBuilder(options))
        {
            builder.Append(Encoding.UTF8.GetBytes("\"old\""));
            var (data, metadata) = builder.Seal();
            await store.SealAsync(oldChunkId, data, metadata with { ChunkId = oldChunkId.Value }, TestContext.CancellationToken);
        }

        var oldChunk = new StoredChunk {
            Id = oldChunkId,
            ChunkFilePath = Path.Combine(_storagePath, "sealed", $"{oldChunkId.Value}.chunk"),
            MetadataFilePath = Path.Combine(_storagePath, "sealed", $"{oldChunkId.Value}.meta.json"),
            Metadata = new ChunkMetadata {
                ChunkId = oldChunkId.Value,
                CreatedUtc = DateTimeOffset.UtcNow.AddMinutes(-1),
                RecordCount = 1,
                PayloadBytes = options.MaxDiskBytes,
                Checksum = "placeholder"
            }
        };
        catalog.AddAvailable(oldChunk);

        using var buffer = new DurableBuffer<string>(
            new JsonRecordSerializer<string>(),
            store,
            options,
            metrics,
            events,
            backpressure,
            (chunk, _) => {
                catalog.AddAvailable(chunk);
                sealedChunks.Add(chunk);
                return ValueTask.CompletedTask;
            },
            async ct => {
                if (!catalog.TryRemoveOldestAvailable(out var oldest))
                {
                    return false;
                }

                await store.DeleteAsync(oldest, ct);
                metrics.AddDiskBytes(-oldest.Metadata.PayloadBytes);
                metrics.RecordDropped(oldest.Metadata.RecordCount);
                return true;
            });
        metrics.AddDiskBytes(options.MaxDiskBytes);

        var result = await buffer.WriteAsync("new", TestContext.CancellationToken);
        await buffer.FlushAsync(TestContext.CancellationToken);

        Assert.AreEqual(BufferWriteStatus.DroppedOldestAndAccepted, result.Status);
        Assert.IsFalse(File.Exists(Path.Combine(_storagePath, "sealed", $"{oldChunkId.Value}.chunk")));
        Assert.AreEqual(1, sealedChunks.Count);
        var newChunk = sealedChunks[0];
        Assert.AreNotEqual(oldChunkId, newChunk.Id);
    }

    private long StoredBytes(string directory) =>
        Directory.EnumerateFiles(Path.Combine(_storagePath, directory))
            .Sum(path => new FileInfo(path).Length);

    [TestMethod]
    public async Task Seal_AccountsForChunkAndMetadataFileLengths()
    {
        await using var host = new DurableBufferHost<string>(
            new DurableBufferOptions { StoragePath = _storagePath, MaxChunkRecords = 1 },
            new JsonRecordSerializer<string>());
        var token = TestContext.CancellationToken;
        await host.StartAsync(token);
        Assert.IsTrue((await host.Writer.WriteAsync("record", token)).IsAccepted);
        Assert.AreEqual(StoredBytes("sealed"), host.Writer.GetSnapshot().DiskBytesUsed);
    }

    [TestMethod]
    [DataRow(false)]
    [DataRow(true)]
    public async Task Complete_ReleasesAllStoredBytes(bool recoverFirst)
    {
        var options = new DurableBufferOptions { StoragePath = _storagePath, MaxChunkRecords = 1 };
        var token = TestContext.CancellationToken;
        if (recoverFirst)
        {
            await using var original = new DurableBufferHost<string>(options, new JsonRecordSerializer<string>());
            await original.StartAsync(token);
            Assert.IsTrue((await original.Writer.WriteAsync("recovered", token)).IsAccepted);
            await original.StopAsync(token);
        }

        await using var host = new DurableBufferHost<string>(options, new JsonRecordSerializer<string>());
        await host.StartAsync(token);
        if (!recoverFirst)
            Assert.IsTrue((await host.Writer.WriteAsync("new", token)).IsAccepted);
        var chunk = await host.Reader.SealedChunks.ReadAsync(token);
        await host.Reader.CompleteAsync(chunk, token);
        Assert.AreEqual(0L, StoredBytes("sealed"));
        Assert.AreEqual(0L, host.Writer.GetSnapshot().DiskBytesUsed);
    }

    [TestMethod]
    [DataRow(false)]
    [DataRow(true)]
    public async Task DeadLetter_AccountsForActualRetainedBytes(bool evictImmediately)
    {
        await using var host = new DurableBufferHost<string>(
            new DurableBufferOptions {
                StoragePath = _storagePath,
                MaxChunkRecords = 1,
                MaxDeadLetterBytes = evictImmediately ? 1 : long.MaxValue
            }, new JsonRecordSerializer<string>());
        var token = TestContext.CancellationToken;
        await host.StartAsync(token);
        Assert.IsTrue((await host.Writer.WriteAsync("record", token)).IsAccepted);
        var chunk = await host.Reader.SealedChunks.ReadAsync(token);
        await host.Reader.DeadLetterAsync(chunk, "test", token);
        var snapshot = host.Writer.GetSnapshot();
        Assert.AreEqual(StoredBytes("deadletter"), snapshot.DeadLetterBytesUsed);
        Assert.AreEqual(0L, snapshot.DiskBytesUsed);
        Assert.AreEqual(evictImmediately ? 1L : 0L, snapshot.ChunksDeadLetterEvictedTotal);
    }

    [TestMethod]
    public async Task DropOldest_CountsEveryRecordAndReleasesEveryStoredByte()
    {
        await using var host = new DurableBufferHost<string>(
            new DurableBufferOptions {
                StoragePath = _storagePath,
                MaxChunkRecords = 3,
                MaxChunkBytes = 4096,
                MaxDiskBytes = 5000,
                MaxInFlightChunks = 1,
                FullPolicy = BufferFullPolicy.DropOldest
            }, new JsonRecordSerializer<string>());
        var token = TestContext.CancellationToken;
        await host.StartAsync(token);
        for (var i = 0; i < 3; i++)
            Assert.IsTrue((await host.Writer.WriteAsync(new string('a', 1000), token)).IsAccepted);
        var held = await host.Reader.SealedChunks.ReadAsync(token);
        for (var i = 0; i < 3; i++)
            Assert.IsTrue((await host.Writer.WriteAsync(new string('b', 1000), token)).IsAccepted);

        Assert.AreEqual(1, host.Writer.GetSnapshot().AvailableChunks);
        var result = await host.Writer.WriteAsync("new", token);
        Assert.AreEqual(BufferWriteStatus.DroppedOldestAndAccepted, result.Status);
        Assert.AreEqual(3L, host.Writer.GetSnapshot().RecordsDroppedTotal);
        Assert.AreEqual(StoredBytes("sealed"), host.Writer.GetSnapshot().DiskBytesUsed);
        await host.Reader.CompleteAsync(held, token);
        Assert.AreEqual(0L, host.Writer.GetSnapshot().DiskBytesUsed);
    }

    [TestMethod]
    [DataRow(false)]
    [DataRow(true)]
    public async Task Complete_DeleteFailureDoesNotReportCompletionAndCanRetry(bool failSidecar)
    {
        var fail = true;
        await using var host = new DurableBufferHost<string>(
            new DurableBufferOptions { StoragePath = _storagePath, MaxChunkRecords = 1 },
            new JsonRecordSerializer<string>(), null,
            path => {
                if (fail && path.EndsWith(failSidecar ? ".meta.json" : ".chunk", StringComparison.Ordinal))
                    throw new IOException("Injected delete failure");
                File.Delete(path);
            });
        var token = TestContext.CancellationToken;
        await host.StartAsync(token);
        Assert.IsTrue((await host.Writer.WriteAsync("retained", token)).IsAccepted);
        var chunk = await host.Reader.SealedChunks.ReadAsync(token);
        await Assert.ThrowsExactlyAsync<IOException>(() => host.Reader.CompleteAsync(chunk, token).AsTask());
        var failed = host.Writer.GetSnapshot();
        Assert.AreEqual(0L, failed.ChunksCompletedTotal);
        Assert.AreEqual(1, failed.InFlightChunks);
        Assert.AreEqual(StoredBytes("sealed"), failed.DiskBytesUsed);
        Assert.IsTrue(File.Exists(chunk.MetadataFilePath));
        Assert.AreEqual(!failSidecar, File.Exists(chunk.ChunkFilePath));

        fail = false;
        await host.Reader.CompleteAsync(chunk, token);
        Assert.AreEqual(1L, host.Writer.GetSnapshot().ChunksCompletedTotal);
        Assert.AreEqual(0L, host.Writer.GetSnapshot().DiskBytesUsed);
        Assert.AreEqual(0L, StoredBytes("sealed"));
    }

    [TestMethod]
    [DataRow(false)]
    [DataRow(true)]
    public async Task DropOldest_DeleteFailureAccountsForActualPayloadRemoval(bool failSidecar)
    {
        var fail = true;
        await using var host = new DurableBufferHost<string>(
            new DurableBufferOptions {
                StoragePath = _storagePath, MaxChunkRecords = 3, MaxChunkBytes = 4096,
                MaxDiskBytes = 5000, MaxInFlightChunks = 1, FullPolicy = BufferFullPolicy.DropOldest
            }, new JsonRecordSerializer<string>(), null,
            path => {
                if (fail && path.EndsWith(failSidecar ? ".meta.json" : ".chunk", StringComparison.Ordinal))
                    throw new IOException("Injected delete failure");
                File.Delete(path);
            });
        var token = TestContext.CancellationToken;
        await host.StartAsync(token);
        for (var i = 0; i < 3; i++)
            Assert.IsTrue((await host.Writer.WriteAsync(new string('a', 1000), token)).IsAccepted);
        var held = await host.Reader.SealedChunks.ReadAsync(token);
        for (var i = 0; i < 3; i++)
            Assert.IsTrue((await host.Writer.WriteAsync(new string('b', 1000), token)).IsAccepted);

        await Assert.ThrowsExactlyAsync<IOException>(() => host.Writer.WriteAsync("new", token).AsTask());
        Assert.AreEqual(failSidecar ? 3L : 0L, host.Writer.GetSnapshot().RecordsDroppedTotal);
        Assert.AreEqual(failSidecar ? 0 : 1, host.Writer.GetSnapshot().AvailableChunks);
        Assert.AreEqual(6L, host.Writer.GetSnapshot().RecordsAcceptedTotal);
        Assert.AreEqual(StoredBytes("sealed"), host.Writer.GetSnapshot().DiskBytesUsed);
        fail = false;
        var result = await host.Writer.WriteAsync("new", token);
        Assert.AreEqual(failSidecar ? BufferWriteStatus.Accepted : BufferWriteStatus.DroppedOldestAndAccepted, result.Status);
        Assert.AreEqual(3L, host.Writer.GetSnapshot().RecordsDroppedTotal);
        await host.Reader.CompleteAsync(held, token);
    }

    [TestMethod]
    public async Task DeadLetter_MoveSidecarFailureRetainsOriginalPair()
    {
        await using var host = new DurableBufferHost<string>(
            new DurableBufferOptions { StoragePath = _storagePath, MaxChunkRecords = 1 },
            new JsonRecordSerializer<string>());
        var token = TestContext.CancellationToken;
        await host.StartAsync(token);
        Assert.IsTrue((await host.Writer.WriteAsync("retained", token)).IsAccepted);
        var chunk = await host.Reader.SealedChunks.ReadAsync(token);
        var obstruction = Path.Combine(_storagePath, "deadletter", Path.GetFileName(chunk.MetadataFilePath));
        File.WriteAllText(obstruction, "existing");
        await Assert.ThrowsExactlyAsync<IOException>(() => host.Reader.DeadLetterAsync(chunk, "test", token).AsTask());
        Assert.IsTrue(File.Exists(chunk.ChunkFilePath));
        Assert.IsTrue(File.Exists(chunk.MetadataFilePath));
        Assert.AreEqual(0L, host.Writer.GetSnapshot().ChunksDeadLetteredTotal);
        Assert.AreEqual(StoredBytes("sealed"), host.Writer.GetSnapshot().DiskBytesUsed);
        Assert.AreEqual("existing", File.ReadAllText(obstruction));
        File.Delete(obstruction);
        await host.Reader.DeadLetterAsync(chunk, "test", token);
        Assert.AreEqual(1L, host.Writer.GetSnapshot().ChunksDeadLetteredTotal);
        Assert.AreEqual(0L, host.Writer.GetSnapshot().DiskBytesUsed);
        Assert.AreEqual(StoredBytes("deadletter"), host.Writer.GetSnapshot().DeadLetterBytesUsed);
    }

    [TestMethod]
    [DataRow(false)]
    [DataRow(true)]
    public async Task DeadLetter_EvictionFailureDoesNotReportSuccessfulEviction(bool failSidecar)
    {
        await using var host = new DurableBufferHost<string>(
            new DurableBufferOptions { StoragePath = _storagePath, MaxChunkRecords = 1, MaxDeadLetterBytes = 1 },
            new JsonRecordSerializer<string>(), null,
            path => {
                if (path.EndsWith(failSidecar ? ".meta.json" : ".chunk", StringComparison.Ordinal))
                    throw new IOException("Injected delete failure");
                File.Delete(path);
            });
        var token = TestContext.CancellationToken;
        await host.StartAsync(token);
        Assert.IsTrue((await host.Writer.WriteAsync("retained", token)).IsAccepted);
        var chunk = await host.Reader.SealedChunks.ReadAsync(token);
        await host.Reader.DeadLetterAsync(chunk, "test", token);
        var snapshot = host.Writer.GetSnapshot();
        Assert.AreEqual(1L, snapshot.ChunksDeadLetteredTotal);
        Assert.AreEqual(0L, snapshot.ChunksDeadLetterEvictedTotal);
        Assert.AreEqual(failSidecar ? 1 : 2, Directory.GetFiles(Path.Combine(_storagePath, "deadletter")).Length);
        Assert.AreEqual(StoredBytes("deadletter"), snapshot.DeadLetterBytesUsed);
        Assert.AreEqual(0L, snapshot.DiskBytesUsed);
    }

    private sealed class EventCollector(List<BufferEvent> events) : IObserver<BufferEvent>
    {
        public void OnCompleted() { }
        public void OnError(Exception error) { }
        public void OnNext(BufferEvent value)
        {
            lock (events)
            {
                events.Add(value);
            }
        }
    }

    public TestContext TestContext { get; set; }
}