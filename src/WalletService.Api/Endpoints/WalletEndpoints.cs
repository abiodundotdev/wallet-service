using Microsoft.AspNetCore.Mvc;
using Microsoft.EntityFrameworkCore;
using WalletService.Api.Infrastructure;
using WalletService.Domain;

namespace WalletService.Api.Endpoints;

public sealed record OpenWalletRequest(string OwnerId, string Currency);
public sealed record WalletView(Guid Id, string OwnerId, string Currency, long Balance, long Held, long Available, string Status, long Version);
public sealed record TransferRequest(Guid FromWalletId, Guid ToWalletId, long Amount);
public sealed record HoldRequest(long Amount, string Reference);
public sealed record LedgerCheck(bool Balanced, int Transactions, IReadOnlyList<Guid> UnbalancedTransactions, IReadOnlyList<Guid> WalletsNotMatchingLedger);

public static class WalletEndpoints
{
    public static void MapWalletEndpoints(this IEndpointRouteBuilder app)
    {
        var wallets = app.MapGroup("/wallets").WithTags("Wallets");

        wallets.MapPost("/", async (OpenWalletRequest r, WalletDbContext db, TimeProvider clock, CancellationToken ct) =>
        {
            var wallet = Wallet.Open(r.OwnerId, r.Currency, clock.GetUtcNow());
            db.Wallets.Add(wallet);
            await db.SaveChangesAsync(ct);
            return Results.Created($"/wallets/{wallet.Id}", View(wallet));
        });

        wallets.MapGet("/{id:guid}", async (Guid id, WalletDbContext db, CancellationToken ct) =>
            await db.Wallets.AsNoTracking().FirstOrDefaultAsync(w => w.Id == id, ct) is { } w ? Results.Ok(View(w)) : Results.NotFound());

        wallets.MapGet("/{id:guid}/entries", async (Guid id, WalletDbContext db, CancellationToken ct, int limit = 50) =>
            Results.Ok(await db.Entries.AsNoTracking().Where(e => e.WalletId == id).OrderByDescending(e => e.Id).Take(Math.Clamp(limit, 1, 500))
                .Select(e => new { e.TransactionId, e.Amount, e.BalanceAfter, e.CreatedAt }).ToListAsync(ct)));

        // Client-supplied Idempotency-Key header on every money movement: a retried request returns the first result.
        wallets.MapPost("/{id:guid}/holds", async (Guid id, HoldRequest r, [FromHeader(Name = "Idempotency-Key")] string? key, WalletOperations ops, CancellationToken ct) =>
            RequireKey(key) ?? Created(await ops.PlaceHoldAsync($"api:{key}", id, r.Amount, r.Reference, ct)));

        app.MapPost("/transfers", async (TransferRequest r, [FromHeader(Name = "Idempotency-Key")] string? key, WalletOperations ops, CancellationToken ct) =>
            RequireKey(key) ?? Created(await ops.TransferAsync($"api:{key}", r.FromWalletId, r.ToWalletId, r.Amount, ct))).WithTags("Transfers");

        var holds = app.MapGroup("/holds").WithTags("Holds");
        holds.MapPost("/{id:guid}/capture", async (Guid id, WalletOperations ops, CancellationToken ct) => Results.Ok(await ops.CaptureHoldAsync(id, ct)));
        holds.MapPost("/{id:guid}/release", async (Guid id, WalletOperations ops, CancellationToken ct) => Results.Ok(await ops.ReleaseHoldAsync(id, ct)));

        // Ledger integrity check for operations and alerting: every transaction sums to zero, and every wallet
        // balance equals the sum of its ledger lines.
        app.MapGet("/ledger/check", async (WalletDbContext db, CancellationToken ct) =>
        {
            var byTx = await db.Entries.AsNoTracking().GroupBy(e => e.TransactionId).Select(g => new { g.Key, Sum = g.Sum(e => e.Amount) }).ToListAsync(ct);
            var byWallet = await db.Entries.AsNoTracking().Where(e => e.WalletId != null).GroupBy(e => e.WalletId!.Value)
                .Select(g => new { g.Key, Sum = g.Sum(e => e.Amount) }).ToDictionaryAsync(x => x.Key, x => x.Sum, ct);
            var balances = await db.Wallets.AsNoTracking().Select(w => new { w.Id, w.Balance }).ToListAsync(ct);
            var unbalanced = byTx.Where(t => t.Sum != 0).Select(t => t.Key).ToList();
            var mismatched = balances.Where(w => byWallet.GetValueOrDefault(w.Id) != w.Balance).Select(w => w.Id).ToList();
            return Results.Ok(new LedgerCheck(unbalanced.Count == 0 && mismatched.Count == 0, byTx.Count, unbalanced, mismatched));
        }).WithTags("Operations");
    }

    private static IResult? RequireKey(string? key) =>
        string.IsNullOrWhiteSpace(key) || key.Length > 100
            ? Results.Problem(title: "Idempotency-Key header required", detail: "Send a unique key (up to 100 characters) per operation.", statusCode: 400)
            : null;

    private static IResult Created(TxResult r) => r.Duplicate ? Results.Ok(r) : Results.Created($"/transactions/{r.TransactionId}", r);

    private static WalletView View(Wallet w) => new(w.Id, w.OwnerId, w.Currency, w.Balance, w.Held, w.Available, w.Status.ToString(), w.Version);
}
