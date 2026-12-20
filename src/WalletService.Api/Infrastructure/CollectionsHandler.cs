using System.Text.Json;
using WalletService.Domain;

namespace WalletService.Api.Infrastructure;

/// <summary>A confirmed mobile-money collection into a wallet (amount in minor units).</summary>
public sealed record MobileMoneyCollection(string Provider, string TransactionId, Guid WalletId, long Amount, string Currency, DateTimeOffset ReceivedAt);

/// <summary>
/// Consumes mobile-money.collections and credits the wallet. The provider's transaction id is the idempotency key,
/// so a redelivered message is a replay, never a second credit. An unknown wallet, a currency mismatch or a frozen
/// wallet will not succeed on retry, so those go straight to the dead-letter topic for the payments team.
/// </summary>
public sealed class CollectionsHandler(WalletOperations operations) : IMessageHandler
{
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);

    public async Task HandleAsync(string topic, string key, string payload, CancellationToken ct)
    {
        var c = JsonSerializer.Deserialize<MobileMoneyCollection>(payload, Json) ?? throw new NonRetryableMessageException("Empty message");
        if (string.IsNullOrWhiteSpace(c.Provider) || string.IsNullOrWhiteSpace(c.TransactionId) || c.Amount <= 0)
            throw new NonRetryableMessageException("A collection needs a provider, a transaction id and a positive amount.");
        try
        {
            await operations.TopUpAsync(c.Provider, c.TransactionId, c.WalletId, c.Amount, c.Currency, ct);
        }
        catch (Exception e) when (e is WalletNotFoundException or WalletRuleException or IdempotencyConflictException)
        {
            throw new NonRetryableMessageException(e.Message, e);
        }
    }
}
