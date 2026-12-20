namespace WalletService.Domain;

public enum HoldStatus { Active, Captured, Released }

/// <summary>Money reserved for a pending withdrawal. Moves Active → Captured or Active → Released, once.</summary>
public sealed class Hold
{
    public Guid Id { get; private set; }
    public Guid WalletId { get; private set; }
    public long Amount { get; private set; }
    public string Reference { get; private set; } = "";
    public HoldStatus Status { get; private set; }
    public DateTimeOffset CreatedAt { get; private set; }
    public DateTimeOffset? SettledAt { get; private set; }

    private Hold() { }

    public static Hold Place(Wallet wallet, long amount, string reference, DateTimeOffset now)
    {
        wallet.Hold(amount);
        return new Hold { Id = Guid.NewGuid(), WalletId = wallet.Id, Amount = amount, Reference = reference, CreatedAt = now };
    }

    /// <summary>Returns false when the hold is already settled the same way (a retried call); throws if settled the other way.</summary>
    public bool Capture(Wallet wallet, DateTimeOffset now) => Settle(HoldStatus.Captured, () => wallet.CaptureHold(Amount), now);

    public bool Release(Wallet wallet, DateTimeOffset now) => Settle(HoldStatus.Released, () => wallet.ReleaseHold(Amount), now);

    private bool Settle(HoldStatus target, Action apply, DateTimeOffset now)
    {
        if (Status == target) return false;
        if (Status != HoldStatus.Active) throw new WalletRuleException($"Hold {Id} is already {Status}.");
        apply();
        Status = target;
        SettledAt = now;
        return true;
    }
}
