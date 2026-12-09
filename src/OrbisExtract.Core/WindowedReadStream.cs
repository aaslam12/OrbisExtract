using System;
using System.IO;
using System.Collections.Generic;
using System.Threading;

namespace OrbisExtract.Core;

/// <summary>Bounded aligned read cache for seekable, high-latency streams.
/// Owns neither the source nor its lifetime. Intended for a single reader.</summary>
public sealed class WindowedReadStream : Stream
{
    private readonly Stream source;
    private readonly int blockSize, capacity;
    private readonly CancellationToken token;
    private readonly Dictionary<long, (byte[] Data, LinkedListNode<long> Node)> blocks = new();
    private readonly LinkedList<long> lru = new();
    private readonly long length;
    private long position;
    private bool disposed;

    public WindowedReadStream(Stream source, CancellationToken token = default,
        int blockSize = 4 * 1024 * 1024, int capacity = 8)
    {
        if (!source.CanRead || !source.CanSeek) throw new ArgumentException("Seekable source required.");
        if (blockSize <= 0 || capacity <= 0) throw new ArgumentOutOfRangeException();
        this.source = source; this.token = token;
        this.blockSize = blockSize; this.capacity = capacity;
        length = source.Length; position = source.Position;
    }
    public override bool CanRead => !disposed;
    public override bool CanSeek => !disposed;
    public override bool CanWrite => false;
    public override long Length => length;
    public override long Position { get => position; set => Seek(value, SeekOrigin.Begin); }
    public override void Flush() { }
    private byte[] GetBlock(long index)
    {
        token.ThrowIfCancellationRequested();
        if (blocks.TryGetValue(index, out var cached))
        {
            lru.Remove(cached.Node); lru.AddFirst(cached.Node);
            return cached.Data;
        }
        long start = index * (long)blockSize;
        int size = (int)Math.Min(blockSize, length - start);
        byte[] data;
        if (blocks.Count >= capacity)
        {
            var last = lru.Last!;
            data = blocks[last.Value].Data;
            blocks.Remove(last.Value); lru.RemoveLast();
            if (data.Length != size) data = new byte[size];
        }
        else data = new byte[size];
        source.Seek(start, SeekOrigin.Begin);
        int done = 0;
        while (done < size)
        {
            token.ThrowIfCancellationRequested();
            int n = source.Read(data, done, size - done);
            if (n == 0) throw new EndOfStreamException("Source truncated during cached read.");
            done += n;
        }
        blocks.Add(index, (data, lru.AddFirst(index)));
        return data;
    }
    public override int Read(byte[] buffer, int offset, int count) => Read(buffer.AsSpan(offset, count));
    public override int Read(Span<byte> buffer)
    {
        if (disposed) throw new ObjectDisposedException(nameof(WindowedReadStream));
        token.ThrowIfCancellationRequested();
        int total = 0;
        while (!buffer.IsEmpty && position < length)
        {
            var data = GetBlock(position / blockSize);
            int offset = (int)(position % blockSize);
            int n = Math.Min(buffer.Length, data.Length - offset);
            data.AsSpan(offset, n).CopyTo(buffer);
            position += n; total += n; buffer = buffer[n..];
        }
        return total;
    }
    public override long Seek(long offset, SeekOrigin origin)
    {
        if (disposed) throw new ObjectDisposedException(nameof(WindowedReadStream));
        long next = checked(origin switch { SeekOrigin.Begin => offset, SeekOrigin.Current => position + offset, SeekOrigin.End => length + offset, _ => throw new ArgumentOutOfRangeException(nameof(origin)) });
        if (next < 0) throw new IOException("Negative seek.");
        return position = next;
    }
    public override void SetLength(long value) => throw new NotSupportedException();
    public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
    protected override void Dispose(bool disposing)
    {
        if (disposing) { disposed = true; blocks.Clear(); lru.Clear(); }
        base.Dispose(disposing);
    }
}
