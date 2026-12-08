using System.Threading.Channels;
using DeltaZulu.DurableBuffer.Abstractions;
using DeltaZulu.DurableBuffer.Chunks;
using DeltaZulu.DurableBuffer.Metrics;
using DeltaZulu.DurableBuffer.Storage;

namespace DeltaZulu.DurableBuffer;

internal sealed class DurableBufferReader : IDurableBufferReader
{
    private readonly ChannelReader<StoredChunk> _channelReader;
    private readonly BufferEventBroadcaster _events;
    private readonly BufferMetricsCounter _metrics;
    private readonly Func<StoredChunk, CancellationToken, ValueTask>? _onChunkReleased;
    private readonly Action<StoredChunk>? _onChunkTerminal;
    private readonly Action? _signalSpaceAvailable;
    private readonly IChunkStore _store;

    public DurableBufferReader(
        ChannelReader<StoredChunk> channelReader,
        IChunkStore store,
        BufferMetricsCounter metrics,
        BufferEventBroadcaster events,
        Action? signalSpaceAvailable = null,
        Func<StoredChunk, CancellationToken, ValueTask>? onChunkReleased = null,
        Action<StoredChunk>? onChunkTerminal = null)
    {
        _channelReader = channelReader;
        _store = store;
        _metrics = metrics;
        _events = events;
        _signalSpaceAvailable = signalSpaceAvailable;
        _onChunkReleased = onChunkReleased;
        _onChunkTerminal = onChunkTerminal;
    }

    public ChannelReader<StoredChunk> SealedChunks => _channelReader;

    public async ValueTask CompleteAsync(
        StoredChunk chunk,
        CancellationToken cancellationToken = default)
    {
        var storedBytes = FileChunkStore.GetChunkFileBytes(chunk);
        try
        {
            await _store.DeleteAsync(chunk, cancellationToken);
        }
        finally
        {
            AccountRemovedBytes(chunk, storedBytes);
        }
        _metrics.ChunkCompleted();
        _onChunkTerminal?.Invoke(chunk);
        _signalSpaceAvailable?.Invoke();
        _events.Publish(BufferEvent.Create(
            BufferEventType.BufferChunkCompleted, chunk.Id.Value, chunk: chunk));
    }

    public async ValueTask DeadLetterAsync(
        StoredChunk chunk,
        string? reason = null,
        CancellationToken cancellationToken = default)
    {
        var storedBytes = FileChunkStore.GetChunkFileBytes(chunk);
        StoredChunk deadLettered;
        try
        {
            deadLettered = await _store.MoveToDeadLetterAsync(chunk, cancellationToken);
        }
        finally
        {
            AccountRemovedBytes(chunk, storedBytes);
        }
        _onChunkTerminal?.Invoke(chunk);
        _signalSpaceAvailable?.Invoke();
        _metrics.ChunkDeadLettered();
        _events.Publish(BufferEvent.Create(
            BufferEventType.BufferChunkDeadLettered, deadLettered.Id.Value,
            detail: reason, chunk: deadLettered));
    }

    private void AccountRemovedBytes(StoredChunk chunk, long storedBytes)
    {
        var removedBytes = storedBytes - FileChunkStore.GetChunkFileBytes(chunk);
        _metrics.AddDiskBytes(-removedBytes);
    }

    public async ValueTask ReleaseAsync(
            StoredChunk chunk,
        CancellationToken cancellationToken = default)
    {
        if (_onChunkReleased is not null)
        {
            await _onChunkReleased(chunk, cancellationToken);
        }
        _metrics.ChunkReleased();
        _events.Publish(BufferEvent.Create(
            BufferEventType.BufferChunkReleased, chunk.Id.Value,
            detail: "Released for retry", chunk: chunk));
    }
}
