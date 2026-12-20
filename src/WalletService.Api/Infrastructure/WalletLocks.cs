using System.Collections.Concurrent;
using Microsoft.EntityFrameworkCore;

namespace WalletService.Api.Infrastructure;

/// <summary>
/// Mutual exclusion on wallets, deadlock-free.
///
/// A transfer from A to B and a transfer from B to A at the same moment would deadlock if each locked its source
/// first: one holds A and waits for B, the other holds B and waits for A. So every operation locks the wallets it
/// touches in one global order (by id), whatever the direction of the payment. Nobody can then hold a later wallet
/// while waiting for an earlier one, so a cycle of waits cannot form.
///
/// PostgreSQL: SELECT ... FOR UPDATE on each wallet row, in id order, held until the transaction ends, across every
/// replica. SQLite (tests): an in-process lock per wallet, taken in the same order.
/// </summary>
public sealed class WalletLocks
{
    private readonly ConcurrentDictionary<Guid, SemaphoreSlim> _local = new();

    public static IReadOnlyList<Guid> LockOrder(IEnumerable<Guid> ids) =>
        ids.Distinct().OrderBy(id => id.ToString("N"), StringComparer.Ordinal).ToList();

    /// <summary>Must be called inside an open transaction.</summary>
    public async Task<IAsyncDisposable> AcquireAsync(WalletDbContext db, IEnumerable<Guid> walletIds, CancellationToken ct)
    {
        var ordered = LockOrder(walletIds);
        if (db.Database.IsNpgsql())
        {
            foreach (var id in ordered)
                await db.Database.ExecuteSqlInterpolatedAsync($"""select 1 from wallets where "Id" = {id} for update""", ct);
            return NoRelease.Instance;
        }
        var taken = new List<SemaphoreSlim>(ordered.Count);
        try
        {
            foreach (var id in ordered)
            {
                var gate = _local.GetOrAdd(id, _ => new SemaphoreSlim(1, 1));
                await gate.WaitAsync(ct);
                taken.Add(gate);
            }
        }
        catch
        {
            foreach (var g in taken) g.Release();
            throw;
        }
        return new Release(taken);
    }

    private sealed class Release(List<SemaphoreSlim> gates) : IAsyncDisposable
    {
        public ValueTask DisposeAsync()
        {
            for (var i = gates.Count - 1; i >= 0; i--) gates[i].Release();
            return ValueTask.CompletedTask;
        }
    }

    private sealed class NoRelease : IAsyncDisposable
    {
        public static readonly NoRelease Instance = new();
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }
}
