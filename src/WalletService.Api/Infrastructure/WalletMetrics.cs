using System.Diagnostics;
using System.Diagnostics.Metrics;

namespace WalletService.Api.Infrastructure;

/// <summary>Business metrics exported over OpenTelemetry (OTLP).</summary>
public sealed class WalletMetrics
{
    public const string MeterName = "WalletService";
    private readonly Counter<long> _transactions;
    private readonly Counter<long> _volume;
    private readonly Counter<long> _replays;
    private readonly Counter<long> _declined;
    private readonly Histogram<double> _lockWait;

    public WalletMetrics(IMeterFactory factory)
    {
        var meter = factory.Create(MeterName);
        _transactions = meter.CreateCounter<long>("wallet.transactions");
        _volume = meter.CreateCounter<long>("wallet.volume", unit: "minor units");
        _replays = meter.CreateCounter<long>("wallet.idempotent_replays");
        _declined = meter.CreateCounter<long>("wallet.declined");
        _lockWait = meter.CreateHistogram<double>("wallet.lock_wait", unit: "ms");
    }

    public void Completed(string type, string currency, long amount)
    {
        var tags = new TagList { { "type", type }, { "currency", currency } };
        _transactions.Add(1, tags);
        _volume.Add(amount, tags);
    }

    public void Replay(string type) => _replays.Add(1, new KeyValuePair<string, object?>("type", type));
    public void Declined(string reason) => _declined.Add(1, new KeyValuePair<string, object?>("reason", reason));
    public void LockWait(double ms) => _lockWait.Record(ms);
}
