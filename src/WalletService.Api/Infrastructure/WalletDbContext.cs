using Microsoft.EntityFrameworkCore;
using WalletService.Domain;

namespace WalletService.Api.Infrastructure;

/// <summary>One completed operation. The idempotency key is unique, so a retried request can never run twice.</summary>
public sealed class WalletTransaction
{
    public Guid Id { get; set; } = Guid.NewGuid();
    public string IdempotencyKey { get; set; } = "";
    public string RequestHash { get; set; } = "";
    public string Type { get; set; } = "";
    public long Amount { get; set; }
    public string Currency { get; set; } = "";
    public Guid? SourceWalletId { get; set; }
    public Guid? DestinationWalletId { get; set; }
    public Guid? HoldId { get; set; }
    public DateTimeOffset CreatedAt { get; set; }
}

/// <summary>
/// Double-entry ledger line. Every transaction writes lines that sum to zero: money moves between accounts, it is
/// never created or lost. Accounts are wallets ("wallet:&lt;id&gt;") or external accounts ("external:mtn-momo:NGN",
/// "external:payouts:NGN") that stand for money outside the system.
/// </summary>
public sealed class LedgerEntry
{
    public long Id { get; set; }
    public Guid TransactionId { get; set; }
    public string Account { get; set; } = "";
    public Guid? WalletId { get; set; }
    public long Amount { get; set; }
    public long? BalanceAfter { get; set; }
    public DateTimeOffset CreatedAt { get; set; }
}

/// <summary>Transactional outbox: written in the same database transaction as the money movement it announces.</summary>
public sealed class OutboxMessage
{
    public long Id { get; set; }
    public Guid MessageId { get; set; }
    public string Type { get; set; } = "";
    public string Topic { get; set; } = "";
    public string Key { get; set; } = "";
    public string Payload { get; set; } = "";
    public DateTimeOffset CreatedAt { get; set; }
    public DateTimeOffset? DispatchedAt { get; set; }
    public int Attempts { get; set; }
    public DateTimeOffset? NextAttemptAt { get; set; }
    public string? LastError { get; set; }
}

public sealed class WalletDbContext(DbContextOptions<WalletDbContext> options) : DbContext(options)
{
    public DbSet<Wallet> Wallets => Set<Wallet>();
    public DbSet<Hold> Holds => Set<Hold>();
    public DbSet<WalletTransaction> Transactions => Set<WalletTransaction>();
    public DbSet<LedgerEntry> Entries => Set<LedgerEntry>();
    public DbSet<OutboxMessage> Outbox => Set<OutboxMessage>();

    protected override void OnModelCreating(ModelBuilder b)
    {
        b.Entity<Wallet>(e =>
        {
            e.ToTable("wallets");
            e.HasKey(x => x.Id);
            e.Ignore(x => x.Available);
            e.Property(x => x.OwnerId).HasMaxLength(64);
            e.Property(x => x.Currency).HasMaxLength(3);
            e.Property(x => x.Status).HasConversion<string>().HasMaxLength(16);
            e.Property(x => x.Version).IsConcurrencyToken(); // a last line of defence behind the row locks
            e.HasIndex(x => x.OwnerId);
        });
        b.Entity<Hold>(e =>
        {
            e.ToTable("holds");
            e.HasKey(x => x.Id);
            e.Property(x => x.Status).HasConversion<string>().HasMaxLength(16);
            e.Property(x => x.Reference).HasMaxLength(100);
            e.HasIndex(x => x.WalletId);
        });
        b.Entity<WalletTransaction>(e =>
        {
            e.ToTable("wallet_transactions");
            e.HasIndex(x => x.IdempotencyKey).IsUnique();
            e.Property(x => x.IdempotencyKey).HasMaxLength(200);
            e.Property(x => x.Type).HasMaxLength(32);
        });
        b.Entity<LedgerEntry>(e =>
        {
            e.ToTable("ledger_entries");
            e.HasIndex(x => x.TransactionId);
            e.HasIndex(x => new { x.WalletId, x.Id });
            e.Property(x => x.Account).HasMaxLength(100);
        });
        b.Entity<OutboxMessage>(e =>
        {
            e.ToTable("outbox_messages");
            e.HasIndex(x => x.DispatchedAt);
            e.HasIndex(x => x.MessageId).IsUnique();
        });
    }
}
