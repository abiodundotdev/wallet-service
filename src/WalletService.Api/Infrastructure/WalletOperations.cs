using System.Diagnostics;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Microsoft.EntityFrameworkCore;
using WalletService.Domain;

namespace WalletService.Api.Infrastructure;

public sealed class WalletNotFoundException(Guid id) : Exception($"Wallet {id} not found.");
public sealed class HoldNotFoundException(Guid id) : Exception($"Hold {id} not found.");
public sealed class IdempotencyConflictException(string key)
    : Exception($"Idempotency key '{key}' was already used for a different request.");

public sealed record TxResult(Guid TransactionId, string Type, long Amount, string Currency, Guid? HoldId, bool Duplicate);

public sealed class WalletTopics
{
    public string Transactions { get; set; } = "wallet.transactions";
    public string Collections { get; set; } = "mobile-money.collections";
}

/// <summary>
/// Every money movement runs through ExecuteAsync, which gives it the same guarantees:
/// <list type="number">
/// <item>Idempotency: the key is checked before and again after the locks are taken, and is unique in the
/// database. A replay returns the original transaction; the same key with a different request is a 409.</item>
/// <item>Mutual exclusion: the wallets involved are locked in id order (WalletLocks), so concurrent operations on a
/// wallet run one at a time and opposite transfers cannot deadlock.</item>
/// <item>Atomicity: balances, the transaction row, the double-entry ledger lines and the outbox messages are written
/// in one database transaction.</item>
/// </list>
/// Only successful operations are recorded, so a declined request (insufficient funds) can be retried with the same key.
/// </summary>
public sealed class WalletOperations(WalletDbContext db, WalletLocks locks, WalletTopics topics, TimeProvider clock, WalletMetrics metrics)
{
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);

    public Task<TxResult> TopUpAsync(string provider, string providerTransactionId, Guid walletId, long amount, string currency, CancellationToken ct) =>
        ExecuteAsync($"topup:{provider}:{providerTransactionId}", Hash("topup", walletId, amount, currency), [walletId], "TopUp", async (w, tx) =>
        {
            var wallet = w[walletId];
            if (!string.Equals(wallet.Currency, currency, StringComparison.OrdinalIgnoreCase))
                throw new WalletRuleException($"Top-up currency {currency} does not match wallet currency {wallet.Currency}.");
            wallet.Credit(amount);
            tx.Amount = amount; tx.Currency = wallet.Currency; tx.DestinationWalletId = walletId;
            External(tx, $"external:{provider}:{wallet.Currency}", -amount);
            Entry(tx, wallet, amount);
            await Task.CompletedTask;
        }, ct);

    public Task<TxResult> TransferAsync(string key, Guid from, Guid to, long amount, CancellationToken ct)
    {
        if (from == to) throw new WalletRuleException("Source and destination wallets must differ.");
        return ExecuteAsync(key, Hash("transfer", from, to, amount), [from, to], "Transfer", async (w, tx) =>
        {
            var (source, destination) = (w[from], w[to]);
            if (source.Currency != destination.Currency) throw new WalletRuleException("Wallets hold different currencies.");
            source.Debit(amount);
            destination.Credit(amount);
            tx.Amount = amount; tx.Currency = source.Currency; tx.SourceWalletId = from; tx.DestinationWalletId = to;
            Entry(tx, source, -amount);
            Entry(tx, destination, amount);
            await Task.CompletedTask;
        }, ct);
    }

    /// <summary>Reserves money for a withdrawal. No ledger lines yet: the money has not left the wallet.</summary>
    public Task<TxResult> PlaceHoldAsync(string key, Guid walletId, long amount, string reference, CancellationToken ct) =>
        ExecuteAsync(key, Hash("hold", walletId, amount, reference), [walletId], "HoldPlaced", async (w, tx) =>
        {
            var hold = Hold.Place(w[walletId], amount, reference, clock.GetUtcNow());
            db.Holds.Add(hold);
            tx.Amount = amount; tx.Currency = w[walletId].Currency; tx.SourceWalletId = walletId; tx.HoldId = hold.Id;
            await Task.CompletedTask;
        }, ct);

    /// <summary>The payout succeeded: the held money leaves the wallet for the payouts account.</summary>
    public async Task<TxResult> CaptureHoldAsync(Guid holdId, CancellationToken ct)
    {
        var walletId = await WalletOfHold(holdId, ct);
        return await ExecuteAsync($"hold:{holdId}:capture", Hash("capture", holdId), [walletId], "HoldCaptured", async (w, tx) =>
        {
            var hold = await db.Holds.SingleAsync(h => h.Id == holdId, ct);
            var wallet = w[walletId];
            hold.Capture(wallet, clock.GetUtcNow());
            tx.Amount = hold.Amount; tx.Currency = wallet.Currency; tx.SourceWalletId = walletId; tx.HoldId = holdId;
            Entry(tx, wallet, -hold.Amount);
            External(tx, $"external:payouts:{wallet.Currency}", hold.Amount);
        }, ct);
    }

    /// <summary>The payout failed or was cancelled: the money becomes available again.</summary>
    public async Task<TxResult> ReleaseHoldAsync(Guid holdId, CancellationToken ct)
    {
        var walletId = await WalletOfHold(holdId, ct);
        return await ExecuteAsync($"hold:{holdId}:release", Hash("release", holdId), [walletId], "HoldReleased", async (w, tx) =>
        {
            var hold = await db.Holds.SingleAsync(h => h.Id == holdId, ct);
            hold.Release(w[walletId], clock.GetUtcNow());
            tx.Amount = hold.Amount; tx.Currency = w[walletId].Currency; tx.SourceWalletId = walletId; tx.HoldId = holdId;
        }, ct);
    }

    private async Task<Guid> WalletOfHold(Guid holdId, CancellationToken ct) =>
        await db.Holds.AsNoTracking().Where(h => h.Id == holdId).Select(h => (Guid?)h.WalletId).FirstOrDefaultAsync(ct)
        ?? throw new HoldNotFoundException(holdId);

    private async Task<TxResult> ExecuteAsync(string key, string requestHash, Guid[] walletIds, string type,
        Func<Dictionary<Guid, Wallet>, WalletTransaction, Task> apply, CancellationToken ct)
    {
        for (var attempt = 1; ; attempt++)
        {
            if (await Replay(key, requestHash, ct) is { } replay) return replay;

            await using var dbTx = await db.Database.BeginTransactionAsync(ct);
            var waited = Stopwatch.StartNew();
            await using var held = await locks.AcquireAsync(db, walletIds, ct);
            metrics.LockWait(waited.Elapsed.TotalMilliseconds);
            if (await Replay(key, requestHash, ct) is { } lateReplay) return lateReplay; // finished while we waited

            var wallets = await db.Wallets.Where(w => walletIds.Contains(w.Id)).ToDictionaryAsync(w => w.Id, ct);
            foreach (var id in walletIds) if (!wallets.ContainsKey(id)) throw new WalletNotFoundException(id);

            var tx = new WalletTransaction { IdempotencyKey = key, RequestHash = requestHash, Type = type, CreatedAt = clock.GetUtcNow() };
            db.Transactions.Add(tx);
            try
            {
                await apply(wallets, tx);
            }
            catch (InsufficientFundsException)
            {
                metrics.Declined("insufficient_funds");
                db.ChangeTracker.Clear();
                throw;
            }
            catch
            {
                db.ChangeTracker.Clear();
                throw;
            }
            foreach (var wallet in wallets.Values) Announce(tx, wallet);

            try
            {
                await db.SaveChangesAsync(ct);
                await dbTx.CommitAsync(ct);
            }
            catch (DbUpdateException) when (attempt < 3)
            {
                // Another replica inserted the same idempotency key first (or a wallet changed under us):
                // start again, which will return the replay or redo the work on fresh rows.
                db.ChangeTracker.Clear();
                continue;
            }
            db.ChangeTracker.Clear();
            metrics.Completed(type, tx.Currency, tx.Amount);
            return new(tx.Id, tx.Type, tx.Amount, tx.Currency, tx.HoldId, false);
        }
    }

    private async Task<TxResult?> Replay(string key, string requestHash, CancellationToken ct)
    {
        var existing = await db.Transactions.AsNoTracking().FirstOrDefaultAsync(t => t.IdempotencyKey == key, ct);
        if (existing is null) return null;
        if (existing.RequestHash != requestHash) throw new IdempotencyConflictException(key);
        metrics.Replay(existing.Type);
        return new(existing.Id, existing.Type, existing.Amount, existing.Currency, existing.HoldId, true);
    }

    private void Entry(WalletTransaction tx, Wallet wallet, long amount) =>
        db.Entries.Add(new LedgerEntry
        {
            TransactionId = tx.Id, Account = $"wallet:{wallet.Id}", WalletId = wallet.Id, Amount = amount,
            BalanceAfter = wallet.Balance, CreatedAt = tx.CreatedAt,
        });

    private void External(WalletTransaction tx, string account, long amount) =>
        db.Entries.Add(new LedgerEntry { TransactionId = tx.Id, Account = account, Amount = amount, CreatedAt = tx.CreatedAt });

    /// <summary>One event per wallet touched, keyed by wallet id, so each wallet's events reach consumers in order.</summary>
    private void Announce(WalletTransaction tx, Wallet wallet) =>
        db.Outbox.Add(new OutboxMessage
        {
            MessageId = Guid.NewGuid(), Topic = topics.Transactions, Key = wallet.Id.ToString(), Type = $"Wallet{tx.Type}",
            CreatedAt = tx.CreatedAt,
            Payload = JsonSerializer.Serialize(new
            {
                transactionId = tx.Id, type = tx.Type, walletId = wallet.Id, amount = tx.Amount, currency = wallet.Currency,
                balance = wallet.Balance, held = wallet.Held, available = wallet.Available, holdId = tx.HoldId,
                counterpartyWalletId = wallet.Id == tx.SourceWalletId ? tx.DestinationWalletId : tx.SourceWalletId,
                at = tx.CreatedAt,
            }, Json),
        });

    private static string Hash(params object?[] parts) =>
        Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(string.Join('|', parts))));
}
