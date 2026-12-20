namespace WalletService.Domain;

public enum WalletStatus { Active, Frozen }

public sealed class WalletRuleException(string message) : Exception(message);
public sealed class InsufficientFundsException(Guid walletId, long requested, long available)
    : Exception($"Wallet {walletId} has {available} available, {requested} requested.");

/// <summary>
/// A customer wallet. Money is held in minor units (kobo, cents) as long integers, so there is no rounding anywhere.
/// Balance is what the ledger says the wallet owns; Held is reserved for pending withdrawals; Available = Balance - Held.
/// Every change goes through the methods below, which keep Balance and Held non-negative and Held within Balance.
/// </summary>
public sealed class Wallet
{
    public Guid Id { get; private set; }
    public string OwnerId { get; private set; } = "";
    public string Currency { get; private set; } = "";
    public long Balance { get; private set; }
    public long Held { get; private set; }
    public WalletStatus Status { get; private set; }
    public long Version { get; private set; }
    public DateTimeOffset CreatedAt { get; private set; }

    public long Available => Balance - Held;

    private Wallet() { }

    public static Wallet Open(string ownerId, string currency, DateTimeOffset now)
    {
        if (string.IsNullOrWhiteSpace(ownerId)) throw new WalletRuleException("A wallet needs an owner.");
        if (currency is not { Length: 3 }) throw new WalletRuleException("Currency must be a 3-letter ISO code.");
        return new Wallet { Id = Guid.NewGuid(), OwnerId = ownerId, Currency = currency.ToUpperInvariant(), CreatedAt = now };
    }

    public void Credit(long amount)
    {
        EnsureUsable(amount);
        Balance = checked(Balance + amount);
        Version++;
    }

    public void Debit(long amount)
    {
        EnsureUsable(amount);
        if (amount > Available) throw new InsufficientFundsException(Id, amount, Available);
        Balance -= amount;
        Version++;
    }

    public void Hold(long amount)
    {
        EnsureUsable(amount);
        if (amount > Available) throw new InsufficientFundsException(Id, amount, Available);
        Held += amount;
        Version++;
    }

    /// <summary>The held money leaves the wallet (the withdrawal was paid out).</summary>
    public void CaptureHold(long amount)
    {
        if (amount <= 0 || amount > Held) throw new WalletRuleException("Capture exceeds the held amount.");
        Held -= amount;
        Balance -= amount;
        Version++;
    }

    /// <summary>The withdrawal failed or was cancelled; the money becomes available again.</summary>
    public void ReleaseHold(long amount)
    {
        if (amount <= 0 || amount > Held) throw new WalletRuleException("Release exceeds the held amount.");
        Held -= amount;
        Version++;
    }

    public void Freeze() { Status = WalletStatus.Frozen; Version++; }

    private void EnsureUsable(long amount)
    {
        if (amount <= 0) throw new WalletRuleException("Amount must be positive.");
        if (Status == WalletStatus.Frozen) throw new WalletRuleException($"Wallet {Id} is frozen.");
    }
}
