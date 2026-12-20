using System.Net;
using System.Net.Http.Json;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using WalletService.Api.Endpoints;
using WalletService.Api.Infrastructure;

namespace WalletService.Tests;

public sealed record SentEvent(string Topic, string Key, string Payload, string Type);

public sealed class FakeProducer : IEventProducer
{
    public System.Collections.Concurrent.ConcurrentQueue<SentEvent> Sent { get; } = new();
    public Task ProduceAsync(string topic, string key, string payload, Guid eventId, string eventType, CancellationToken ct,
        IReadOnlyDictionary<string, string>? extraHeaders = null)
    {
        Sent.Enqueue(new(topic, key, payload, eventType));
        return Task.CompletedTask;
    }
}

public sealed class WalletApiFactory : WebApplicationFactory<Program>
{
    public FakeProducer Producer { get; } = new();
    private readonly string _db = Path.Combine(Path.GetTempPath(), $"wallets-{Guid.NewGuid():N}.db");

    protected override void ConfigureWebHost(IWebHostBuilder builder)
    {
        builder.UseSetting("Database:Provider", "Sqlite");
        builder.UseSetting("ConnectionStrings:Wallets", $"Data Source={_db};Default Timeout=60");
        builder.UseSetting("Outbox:Enabled", "false");
        builder.ConfigureServices(s => { s.RemoveAll<IEventProducer>(); s.AddSingleton<IEventProducer>(Producer); });
    }
}

public sealed record Tx(Guid TransactionId, string Type, long Amount, string Currency, Guid? HoldId, bool Duplicate);

public class ApiTests(WalletApiFactory factory) : IClassFixture<WalletApiFactory>
{
    private readonly HttpClient _http = factory.CreateClient();
    private KafkaConsumerWorker<CollectionsHandler> Worker => factory.Services.GetRequiredService<KafkaConsumerWorker<CollectionsHandler>>();

    private async Task<WalletView> OpenAsync(string owner, long topUp = 0)
    {
        var res = await _http.PostAsJsonAsync("/wallets", new OpenWalletRequest(owner, "NGN"));
        Assert.Equal(HttpStatusCode.Created, res.StatusCode);
        var w = (await res.Content.ReadFromJsonAsync<WalletView>())!;
        if (topUp > 0) Assert.Equal(ProcessOutcome.Handled, await TopUp(w.Id, topUp, $"seed-{w.Id:N}"));
        return w;
    }

    private Task<ProcessOutcome> TopUp(Guid wallet, long amount, string txId, string currency = "NGN") =>
        Worker.ProcessAsync("mobile-money.collections", wallet.ToString(),
            $$"""{"provider":"mtn-momo","transactionId":"{{txId}}","walletId":"{{wallet}}","amount":{{amount}},"currency":"{{currency}}","receivedAt":"2026-03-01T09:00:00Z"}""",
            null, default);

    private Task<HttpResponseMessage> Transfer(Guid from, Guid to, long amount, string? key)
    {
        var req = new HttpRequestMessage(HttpMethod.Post, "/transfers") { Content = JsonContent.Create(new TransferRequest(from, to, amount)) };
        if (key is not null) req.Headers.Add("Idempotency-Key", key);
        return _http.SendAsync(req);
    }

    private async Task<WalletView> Get(Guid id) => (await _http.GetFromJsonAsync<WalletView>($"/wallets/{id}"))!;

    private async Task<LedgerCheck> Check() => (await _http.GetFromJsonAsync<LedgerCheck>("/ledger/check"))!;

    [Fact]
    public async Task Kafka_top_ups_credit_once_and_bad_collections_are_dead_lettered()
    {
        var w = await OpenAsync("cus-topup");
        Assert.Equal(ProcessOutcome.Handled, await TopUp(w.Id, 25_000, "MOMO-1"));
        Assert.Equal(ProcessOutcome.Handled, await TopUp(w.Id, 25_000, "MOMO-1")); // redelivered
        Assert.Equal(25_000, (await Get(w.Id)).Balance);

        Assert.Equal(ProcessOutcome.DeadLettered, await TopUp(Guid.NewGuid(), 100, "MOMO-2"));      // unknown wallet
        Assert.Equal(ProcessOutcome.DeadLettered, await TopUp(w.Id, 100, "MOMO-3", currency: "KES")); // wrong currency
        Assert.Equal(2, factory.Producer.Sent.Count(e => e.Topic == "mobile-money.collections.DLT" && e.Payload.Contains("MOMO-")));
    }

    [Fact]
    public async Task Transfers_are_idempotent_on_the_key()
    {
        var a = await OpenAsync("cus-idem-a", 10_000);
        var b = await OpenAsync("cus-idem-b");
        var first = await Transfer(a.Id, b.Id, 4_000, "t-idem-1");
        Assert.Equal(HttpStatusCode.Created, first.StatusCode);
        var replay = await Transfer(a.Id, b.Id, 4_000, "t-idem-1");
        Assert.Equal(HttpStatusCode.OK, replay.StatusCode);
        var (t1, t2) = ((await first.Content.ReadFromJsonAsync<Tx>())!, (await replay.Content.ReadFromJsonAsync<Tx>())!);
        Assert.Equal(t1.TransactionId, t2.TransactionId);
        Assert.True(t2.Duplicate);
        Assert.Equal(6_000, (await Get(a.Id)).Balance);

        Assert.Equal(HttpStatusCode.Conflict, (await Transfer(a.Id, b.Id, 5_000, "t-idem-1")).StatusCode); // same key, different request
        Assert.Equal(HttpStatusCode.BadRequest, (await Transfer(a.Id, b.Id, 1_000, null)).StatusCode);
        Assert.Equal(HttpStatusCode.UnprocessableEntity, (await Transfer(a.Id, b.Id, 1_000_000, "t-idem-2")).StatusCode);
        Assert.Equal(HttpStatusCode.NotFound, (await Transfer(a.Id, Guid.NewGuid(), 1, "t-idem-3")).StatusCode);
    }

    [Fact]
    public async Task Opposite_transfers_at_the_same_time_neither_deadlock_nor_lose_money()
    {
        var a = await OpenAsync("cus-race-a", 100_000);
        var b = await OpenAsync("cus-race-b", 100_000);
        var calls = Enumerable.Range(0, 40).Select(i => i % 2 == 0
            ? Transfer(a.Id, b.Id, 7_000, $"race-ab-{i}")
            : Transfer(b.Id, a.Id, 3_000, $"race-ba-{i}")).ToList();
        var finished = await Task.WhenAll(calls).WaitAsync(TimeSpan.FromSeconds(60)); // a deadlock would hang here
        Assert.All(finished, r => Assert.Equal(HttpStatusCode.Created, r.StatusCode));

        var (wa, wb) = (await Get(a.Id), await Get(b.Id));
        Assert.Equal(100_000 - 20 * 7_000 + 20 * 3_000, wa.Balance);
        Assert.Equal(200_000, wa.Balance + wb.Balance);
        Assert.True((await Check()).Balanced);
    }

    [Fact]
    public async Task Parallel_spending_from_one_wallet_never_overdraws_it()
    {
        var c = await OpenAsync("cus-spend", 50_000);
        var d = await OpenAsync("cus-spend-d");
        var results = await Task.WhenAll(Enumerable.Range(0, 12).Select(i => Transfer(c.Id, d.Id, 5_000, $"spend-{i}")));
        Assert.Equal(10, results.Count(r => r.StatusCode == HttpStatusCode.Created));
        Assert.Equal(2, results.Count(r => r.StatusCode == HttpStatusCode.UnprocessableEntity));
        Assert.Equal(0, (await Get(c.Id)).Balance);
        Assert.Equal(50_000, (await Get(d.Id)).Balance);
    }

    [Fact]
    public async Task Holds_reserve_money_until_captured_or_released()
    {
        var w = await OpenAsync("cus-hold", 50_000);
        var other = await OpenAsync("cus-hold-other");
        var req = new HttpRequestMessage(HttpMethod.Post, $"/wallets/{w.Id}/holds") { Content = JsonContent.Create(new HoldRequest(30_000, "payout-77")) };
        req.Headers.Add("Idempotency-Key", "hold-77");
        var hold = (await (await _http.SendAsync(req)).Content.ReadFromJsonAsync<Tx>())!;
        Assert.Equal(20_000, (await Get(w.Id)).Available);
        Assert.Equal(HttpStatusCode.UnprocessableEntity, (await Transfer(w.Id, other.Id, 25_000, "hold-spend")).StatusCode);

        Assert.Equal(HttpStatusCode.OK, (await _http.PostAsync($"/holds/{hold.HoldId}/capture", null)).StatusCode);
        Assert.Equal(HttpStatusCode.OK, (await _http.PostAsync($"/holds/{hold.HoldId}/capture", null)).StatusCode); // retried
        var after = await Get(w.Id);
        Assert.Equal((20_000L, 0L), (after.Balance, after.Held));
        Assert.Equal(HttpStatusCode.UnprocessableEntity, (await _http.PostAsync($"/holds/{hold.HoldId}/release", null)).StatusCode);
        Assert.True((await Check()).Balanced);
    }

    [Fact]
    public async Task Money_movements_are_published_through_the_outbox_keyed_by_wallet()
    {
        var a = await OpenAsync("cus-pub-a", 9_000);
        var b = await OpenAsync("cus-pub-b");
        Assert.Equal(HttpStatusCode.Created, (await Transfer(a.Id, b.Id, 2_000, "pub-1")).StatusCode);
        await factory.Services.GetRequiredService<OutboxDispatcher>().DispatchPendingAsync(default);
        Assert.Contains(factory.Producer.Sent, e => e.Topic == "wallet.transactions" && e.Key == a.Id.ToString() && e.Type == "WalletTransfer");
        Assert.Contains(factory.Producer.Sent, e => e.Topic == "wallet.transactions" && e.Key == b.Id.ToString() && e.Payload.Contains("\"balance\":2000"));
        Assert.Contains(factory.Producer.Sent, e => e.Key == a.Id.ToString() && e.Type == "WalletTopUp");
    }

    [Fact]
    public async Task Health_endpoints_report_healthy()
    {
        Assert.Equal(HttpStatusCode.OK, (await _http.GetAsync("/health/live")).StatusCode);
        Assert.Equal(HttpStatusCode.OK, (await _http.GetAsync("/health/ready")).StatusCode);
    }
}
