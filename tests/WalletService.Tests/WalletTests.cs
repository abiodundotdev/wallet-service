using WalletService.Domain;

namespace WalletService.Tests;

public class WalletTests
{
    private static readonly DateTimeOffset Now = new(2026, 3, 1, 9, 0, 0, TimeSpan.Zero);

    [Fact]
    public void Debit_beyond_available_is_refused_and_holds_reduce_available()
    {
        var w = Wallet.Open("cus-1", "ngn", Now);
        Assert.Equal("NGN", w.Currency);
        w.Credit(50_000);
        var hold = Hold.Place(w, 30_000, "payout-1", Now);
        Assert.Equal(20_000, w.Available);
        Assert.Throws<InsufficientFundsException>(() => w.Debit(25_000));
        Assert.True(hold.Capture(w, Now));
        Assert.Equal(20_000, w.Balance);
        Assert.Equal(0, w.Held);
        Assert.False(hold.Capture(w, Now));                          // retried capture: no second debit
        Assert.Throws<WalletRuleException>(() => hold.Release(w, Now)); // already captured
    }

    [Fact]
    public void Released_hold_returns_the_money_and_rules_are_enforced()
    {
        var w = Wallet.Open("cus-2", "KES", Now);
        w.Credit(1_000);
        var hold = Hold.Place(w, 600, "payout-2", Now);
        Assert.True(hold.Release(w, Now));
        Assert.Equal(1_000, w.Available);
        Assert.Throws<WalletRuleException>(() => w.Credit(0));
        Assert.Throws<WalletRuleException>(() => Wallet.Open("cus-3", "NAIRA", Now));
        w.Freeze();
        Assert.Throws<WalletRuleException>(() => w.Credit(10));
    }
}
