// SPDX-FileCopyrightText: 2026 Demerzel Solutions Limited
// SPDX-License-Identifier: LGPL-3.0-only

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using Nethermind.Blockchain.Find;
using Nethermind.Blockchain.Receipts;
using Nethermind.Blockchain.Tracing.ParityStyle;
using Nethermind.Core;
using Nethermind.Core.Crypto;
using Nethermind.Core.Specs;
using Nethermind.Evm;
using Nethermind.Facade;
using Nethermind.Int256;
using Nethermind.Logging;

namespace Nethermind.JsonRpc.Modules.Eth.Query;

/// <summary>
/// Manages an optional standalone HIST0003/LVWL0003 index for <see cref="QueryRpcModule"/>
/// enabled via the <c>NETHERMIND_MIP16_DIR</c> environment variable.
/// </summary>
internal sealed class Mip16IndexService : IDisposable
{
    private static readonly ConcurrentDictionary<string, Mip16IndexService> Shared = new();

    private readonly Mip16Index.Engine _engine;
    private readonly IBlockFinder _blockFinder;
    private readonly IBlockchainBridge _blockchainBridge;
    private readonly IReceiptFinder _receiptFinder;
    private readonly ISpecProvider _specProvider;
    private readonly IStoredTraceSource? _traceSource;
    private readonly ILogger _logger;
    private readonly object _syncLock = new();
    private readonly Timer? _timer;

    public Mip16Index.Engine Engine => _engine;

    public static Mip16IndexService? TryOpenShared(
        IBlockFinder blockFinder,
        IBlockchainBridge blockchainBridge,
        IReceiptFinder receiptFinder,
        ISpecProvider specProvider,
        IStoredTraceSource? traceSource,
        ILogManager? logManager = null)
    {
        string? dir = Environment.GetEnvironmentVariable("NETHERMIND_MIP16_DIR");
        if (string.IsNullOrEmpty(dir)) return null;
        string key = Path.GetFullPath(dir);
        return Shared.GetOrAdd(key, k => new Mip16IndexService(k, blockFinder, blockchainBridge, receiptFinder, specProvider, traceSource, startTimer: true, logManager: logManager));
    }

    internal Mip16IndexService(
        string dir,
        IBlockFinder blockFinder,
        IBlockchainBridge blockchainBridge,
        IReceiptFinder receiptFinder,
        ISpecProvider specProvider,
        IStoredTraceSource? traceSource,
        bool startTimer = false,
        ILogManager? logManager = null)
    {
        _engine = Mip16Index.Engine.Open(dir, 1);
        _blockFinder = blockFinder;
        _blockchainBridge = blockchainBridge;
        _receiptFinder = receiptFinder;
        _specProvider = specProvider;
        _traceSource = traceSource;
        _logger = (logManager ?? LimboLogs.Instance).GetClassLogger<Mip16IndexService>();
        if (startTimer)
        {
            _timer = new Timer(_ => SyncToHeadSafe(), null, TimeSpan.Zero, TimeSpan.FromMilliseconds(500));
        }
    }

    internal void SyncToHeadSafe()
    {
        try
        {
            SyncToHead();
        }
        catch (Exception e)
        {
            if (_logger.IsWarn) _logger.Warn($"MIP-16 index background sync failed: {e}");
        }
    }

    public bool Covers(ulong lo, ulong hi, bool needTraces = false) =>
        _engine.CoversRange(lo, hi, needTraces, n => _blockFinder.FindHeader(n)?.Hash?.Bytes.ToArray());

    public bool TryQueryCandidates(
        List<ulong[]> clauses,
        ulong from,
        ulong to,
        bool desc,
        bool needTraces,
        out List<Mip16Index.BlockTx> candidates) =>
        _engine.TryQueryCandidates(
            clauses,
            from,
            to,
            desc,
            needTraces,
            n => _blockFinder.FindHeader(n)?.Hash?.Bytes.ToArray(),
            out candidates);

    public bool TryQueryCandidatesBatchPlan(
        Mip16Index.ClausePlan plan,
        ulong lo,
        ulong hi,
        bool desc,
        bool needTraces,
        int maxBlocks,
        out List<Mip16Index.BlockTx> candidates,
        out ulong lastBlock,
        out bool hasMore) =>
        _engine.TryQueryCandidatesBatchPlan(
            plan,
            lo,
            hi,
            desc,
            needTraces,
            maxBlocks,
            n => _blockFinder.FindHeader(n)?.Hash?.Bytes.ToArray(),
            out candidates,
            out lastBlock,
            out hasMore);

    public void SyncToHead()
    {
        if (!Monitor.TryEnter(_syncLock)) return;
        try
        {
            BlockHeader? head = _blockFinder.Head?.Header;
            if (head is null) return;
            ulong headNum = (ulong)head.Number;

            (ulong lo, ulong hi)? prevRng = _engine.IndexedRange();
            ulong nextNum = _engine.Reconcile(headNum, n => _blockFinder.FindHeader(n)?.Hash?.Bytes.ToArray());
            bool dirty = _engine.IndexedRange() != prevRng;

            if (headNum > 0 && nextNum <= headNum)
            {
                if (_engine.IndexedRange() is null)
                {
                    ulong start = nextNum;
                    bool BlockReady(ulong bn)
                    {
                        // Empty blocks can precede a pruned receipt range. Probe through them.
                        for (; ; bn++)
                        {
                            Block? b = _blockFinder.FindBlock(bn);
                            if (b is null) return false;
                            if (b.Transactions.Length != 0)
                            {
                                try
                                {
                                    return _receiptFinder.Get(b).Length == b.Transactions.Length;
                                }
                                catch (ResourceNotFoundException)
                                {
                                    return false;
                                }
                            }
                            if (bn == headNum) return true;
                        }
                    }
                    if (start <= headNum && !BlockReady(start) && BlockReady(headNum))
                    {
                        ulong lo = start + 1;
                        ulong hi = headNum;
                        while (lo < hi)
                        {
                            ulong mid = lo + (hi - lo) / 2;
                            if (BlockReady(mid)) hi = mid;
                            else lo = mid + 1;
                        }
                        start = lo;
                    }
                    if (start != nextNum)
                    {
                        _engine.SetStartBlockIfEmpty(start);
                        nextNum = start;
                    }
                }
                for (ulong n = nextNum; n <= headNum; n++)
                {
                    Block? block = _blockFinder.FindBlock(n);
                    if (block is null) break;
                    _blockchainBridge.RecoverTxSenders(block);
                    TxReceipt[] receipts = block.Transactions.Length == 0 ? [] : _receiptFinder.Get(block);
                    // Require complete receipts before committing so log queries never silently miss entries.
                    if (block.Transactions.Length > 0 && (receipts is null || receipts.Length != block.Transactions.Length)) break;
                    List<Mip16Index.Posting> posts = ExtractPostings(block, receipts, out bool tracedOk);
                    Hash256? blockHash = block.Hash ?? block.Header.Hash;
                    Hash256? curCanon = _blockFinder.FindHeader(n)?.Hash;
                    if (blockHash is null || curCanon is null || curCanon != blockHash) break;
                    byte[] bhash = blockHash.Bytes.ToArray();
                    byte[] phash = block.Header.ParentHash?.Bytes.ToArray() ?? new byte[32];
                    byte[] miner = block.Header.Beneficiary?.Bytes.ToArray() ?? new byte[20];
                    _engine.PushBlock(new Mip16Index.BlockEvent(n, bhash, phash, miner, block.Header.Timestamp, tracedOk, (uint)block.Transactions.Length, posts));
                    dirty = true;
                }
            }
            if (dirty) _engine.MarkClean();
        }
        catch (Exception e) when (e is IOException or UnauthorizedAccessException or ResourceNotFoundException or InvalidOperationException or ObjectDisposedException)
        {
            // Retry on next timer tick if head moved or files raced mid-sync.
            if (_logger.IsWarn) _logger.Warn($"MIP-16 index sync deferred; will retry: {e.Message}");
        }
        finally
        {
            Monitor.Exit(_syncLock);
        }
    }

    private List<Mip16Index.Posting> ExtractPostings(Block block, TxReceipt[] receipts, out bool tracedOk)
    {
        List<Mip16Index.Posting> posts = [];
        IReleaseSpec spec = _specProvider.GetSpec(block.Header);
        for (int i = 0; i < block.Transactions.Length; i++)
        {
            Transaction tx = block.Transactions[i];
            TxReceipt? rc = i < receipts.Length ? receipts[i] : null;
            Address? sender = tx.SenderAddress ?? rc?.Sender ?? _blockchainBridge.RecoverTxSender(tx, !spec.ValidateChainId);
            if (sender is not null)
            {
                posts.Add(new Mip16Index.Posting(Mip16Index.HashTagAddr(Mip16Index.TagTxFrom, sender.Bytes), (uint)i));
            }
            Address? toAddr = tx.To;
            if (toAddr is not null)
            {
                posts.Add(new Mip16Index.Posting(Mip16Index.HashTagAddr(Mip16Index.TagTxTo, toAddr.Bytes), (uint)i));
                if (tx.Data.Length >= 4)
                {
                    posts.Add(new Mip16Index.Posting(Mip16Index.HashTagAddrSel(Mip16Index.TagTxToSel, toAddr.Bytes, tx.Data.Span[..4]), (uint)i));
                }
            }
            else if (sender is not null)
            {
                toAddr = ContractAddress.From(sender, tx.Nonce);
                posts.Add(new Mip16Index.Posting(Mip16Index.HashTagAddr(Mip16Index.TagTxTo, toAddr.Bytes), (uint)i));
            }
            bool okStatus = rc is null || rc.PostTransactionState is not null || rc.StatusCode == StatusCode.Success;
            if (tx.Value > UInt256.Zero && okStatus)
            {
                if (sender is not null)
                    posts.Add(new Mip16Index.Posting(Mip16Index.HashTagAddr(Mip16Index.TagTxEthOut, sender.Bytes), (uint)i));
                if (toAddr is not null)
                    posts.Add(new Mip16Index.Posting(Mip16Index.HashTagAddr(Mip16Index.TagTxEthIn, toAddr.Bytes), (uint)i));
            }
            if (rc?.Logs is not null)
            {
                foreach (LogEntry lg in rc.Logs)
                {
                    ReadOnlySpan<byte> la = lg.Address.Bytes;
                    posts.Add(new Mip16Index.Posting(Mip16Index.HashTagAddr(Mip16Index.TagLogAddr, la), (uint)i));
                    int tLen = Math.Min(4, lg.Topics.Length);
                    for (int tp = 0; tp < tLen; tp++)
                    {
                        posts.Add(new Mip16Index.Posting(Mip16Index.HashTagTopic(tp, lg.Topics[tp].Bytes), (uint)i));
                    }
                    if (lg.Topics.Length >= 1)
                    {
                        ReadOnlySpan<byte> t0 = lg.Topics[0].Bytes;
                        posts.Add(new Mip16Index.Posting(Mip16Index.HashTagAddrT0(la, t0), (uint)i));
                        if (lg.Topics.Length >= 2)
                            posts.Add(new Mip16Index.Posting(Mip16Index.HashTagT0Ti(Mip16Index.TagLogT0T1, t0, lg.Topics[1].Bytes), (uint)i));
                        if (lg.Topics.Length >= 3)
                            posts.Add(new Mip16Index.Posting(Mip16Index.HashTagT0Ti(Mip16Index.TagLogT0T2, t0, lg.Topics[2].Bytes), (uint)i));
                    }
                }
            }
        }

        tracedOk = block.Transactions.Length == 0;
        if (_traceSource is not null && block.Transactions.Length > 0)
        {
            try
            {
                QueryTraceFilter all = new(null, null, null, IncludeReverted: true, TransfersOnly: false, SelectedFields: null);
                int frameCount = 0;
                foreach ((_, List<QueryFrame> frames) in _traceSource.ReadFrames((ulong)block.Number, (ulong)block.Number, false, all, CancellationToken.None))
                {
                    frameCount += frames.Count;
                    foreach (QueryFrame f in frames)
                    {
                        uint ti = (uint)f.TxPosition;
                        byte[]? fromB = TryParseHexAddr(f.From);
                        byte[]? toB = TryParseHexAddr(f.To);
                        if (fromB is not null)
                            posts.Add(new Mip16Index.Posting(Mip16Index.HashTagAddr(Mip16Index.TagTraceFrom, fromB), ti));
                        if (toB is not null)
                        {
                            posts.Add(new Mip16Index.Posting(Mip16Index.HashTagAddr(Mip16Index.TagTraceTo, toB), ti));
                            if (TryParseHexSel(f.Input, out byte[] sel))
                                posts.Add(new Mip16Index.Posting(Mip16Index.HashTagAddrSel(Mip16Index.TagTraceToSel, toB, sel), ti));
                        }
                        bool nonZeroVal = !string.IsNullOrEmpty(f.Value) && f.Value != "0x0";
                        bool movesValue = nonZeroVal && f.Type is not ("DELEGATECALL" or "CALLCODE");
                        if (movesValue)
                        {
                            if (fromB is not null)
                                posts.Add(new Mip16Index.Posting(Mip16Index.HashTagAddr(Mip16Index.TagEthOut, fromB), ti));
                            if (toB is not null)
                                posts.Add(new Mip16Index.Posting(Mip16Index.HashTagAddr(Mip16Index.TagEthIn, toB), ti));
                            if (f.TraceAddress.Length > 0)
                            {
                                if (fromB is not null)
                                    posts.Add(new Mip16Index.Posting(Mip16Index.HashTagAddr(Mip16Index.TagIntEthOut, fromB), ti));
                                if (toB is not null)
                                    posts.Add(new Mip16Index.Posting(Mip16Index.HashTagAddr(Mip16Index.TagIntEthIn, toB), ti));
                            }
                        }
                    }
                }
                tracedOk = frameCount > 0;
            }
            catch (Exception e) when (e is ResourceNotFoundException or TraceDataLimitExceededException or QueryBudgetExceededException or OperationCanceledException)
            {
                // Stored traces may not cover every block, or a slow legacy replay may exceed its timeout/buffer.
                if (_logger.IsDebug) _logger.Debug($"MIP-16 trace indexing skipped for block {block.Number}: {e.Message}");
            }
        }
        return posts;
    }

    private static byte[]? TryParseHexAddr(string? s)
    {
        if (string.IsNullOrEmpty(s)) return null;
        ReadOnlySpan<char> hex = s.StartsWith("0x", StringComparison.OrdinalIgnoreCase) ? s.AsSpan(2) : s.AsSpan();
        if (hex.Length != 40) return null;
        return Convert.FromHexString(hex);
    }

    private static bool TryParseHexSel(string? s, out byte[] sel)
    {
        sel = [];
        if (string.IsNullOrEmpty(s)) return false;
        ReadOnlySpan<char> hex = s.StartsWith("0x", StringComparison.OrdinalIgnoreCase) ? s.AsSpan(2) : s.AsSpan();
        if (hex.Length < 8) return false;
        sel = Convert.FromHexString(hex[..8]);
        return true;
    }

    private static byte[][]? AddressBytes(QueryRequest r, string key)
    {
        if (!r.Addresses.TryGetValue(key, out HashSet<Address>? set) || set.Count == 0) return null;
        byte[][] outArr = new byte[set.Count][];
        int k = 0;
        foreach (Address a in set) outArr[k++] = a.Bytes.ToArray();
        return outArr;
    }

    public static Mip16Index.ClausePlan BuildTxPlan(QueryRequest r)
    {
        byte[][]? froms = AddressBytes(r, "from");
        byte[][]? tos = AddressBytes(r, "to");
        byte[][]? sels = r.Selectors;
        return (flags, allTraced) => Mip16Index.BuildTxClauses(flags, allTraced, froms, tos, sels);
    }

    public static Mip16Index.ClausePlan BuildLogPlan(QueryRequest r)
    {
        byte[][]? addrs = AddressBytes(r, "address");
        byte[][][]? topics = null;
        if (r.Topics is { Length: > 0 })
        {
            int n = Math.Min(4, r.Topics.Length);
            topics = new byte[n][][];
            for (int tp = 0; tp < n; tp++)
            {
                Hash256[]? set = ExtractTopicSet(r.Topics[tp]);
                if (set is { Length: > 0 })
                {
                    byte[][] arr = new byte[set.Length][];
                    for (int i = 0; i < set.Length; i++) arr[i] = set[i].Bytes.ToArray();
                    topics[tp] = arr;
                }
            }
        }
        return (flags, _) => Mip16Index.BuildLogClauses(flags, addrs, topics);
    }

    private static Hash256[]? ExtractTopicSet(object? topicSpec) => topicSpec switch
    {
        Hash256 h => [h],
        Hash256[] arr when arr.Length > 0 => arr,
        IEnumerable<Hash256> seq => [.. seq],
        _ => null,
    };

    public static Mip16Index.ClausePlan BuildFramePlan(QueryRequest r, bool transfersOnly)
    {
        byte[][]? froms = AddressBytes(r, "from");
        byte[][]? tos = AddressBytes(r, "to");
        byte[][]? sels = transfersOnly ? null : r.Selectors;
        return (flags, _) => Mip16Index.BuildFrameClauses(flags, transfersOnly, froms, tos, sels);
    }

    public void Dispose()
    {
        _timer?.Dispose();
        _engine.Dispose();
    }
}
