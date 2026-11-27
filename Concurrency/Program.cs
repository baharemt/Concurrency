using System.Collections.Concurrent;

var stock = new Inventory(15);
var start = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
var tasks = Enumerable.Range(0, 40).Select(async _ =>
{
    await start.Task;
    return stock.TrySell(2);
}).ToArray();
start.SetResult();
var results = await Task.WhenAll(tasks);
Check("C01 oversell", results.Count(x => x) == 7 && stock.Stock == 1);
Check("C02 invalid", !stock.TrySell(0) && !stock.TrySell(-4) && stock.Stock == 1);
var counter = new Counter();
Parallel.For(0, 200, _ => counter.Increment());
Check("C03 counter", counter.Value == 200);
var a = new Account(1000);
var b = new Account(1000);
await Task.WhenAll(Task.Run(() => Parallel.For(0, 100, _ => a.Transfer(b, 1))),
                   Task.Run(() => Parallel.For(0, 100, _ => b.Transfer(a, 1))))
    .WaitAsync(TimeSpan.FromSeconds(10));
Check("C04 ordered locks", a.Balance == 1000 && b.Balance == 1000 &&
    !a.Transfer(b, 2000));
using var limiter = new Limiter(1);
var held = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
var first = limiter.RunAsync(_ => held.Task, default);
using var cancel = new CancellationTokenSource();
var waiting = limiter.RunAsync(_ => throw new Exception("Unexpected"), cancel.Token);
cancel.Cancel();
try { await waiting; throw new Exception("Expected cancellation"); }
catch (OperationCanceledException) { Check("C05 waiting cancellation", true); }
held.SetResult();
await first;
try { await limiter.RunAsync(_ => throw new IOException(), default); }
catch (IOException) { }
await limiter.RunAsync(_ => Task.CompletedTask, default).WaitAsync(TimeSpan.FromSeconds(5));
Check("C06 release after failure", true);
var calls = 0;
var memo = new Memo<int, int>(n => { Interlocked.Increment(ref calls); return n * 2; });
Parallel.For(0, 30, _ => { if (memo.Get(2) != 4) throw new Exception(); });
Check("C07 lazy winner", calls == 1);

static void Check(string name, bool ok)
{
    if (!ok) throw new InvalidOperationException(name);
    Console.WriteLine($"PASS {name}");
}

sealed class Inventory
{
    private readonly object gate = new();
    private int stock;

    public Inventory(int initial)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(initial);
        stock = initial;
    }

    public int Stock { get { lock (gate) return stock; } }

    public bool TrySell(int quantity)
    {
        if (quantity <= 0) return false;
        lock (gate)
        {
            if (quantity > stock) return false;
            stock -= quantity;
            return true;
        }
    }
}
sealed class Counter
{
    private int value;
    public int Value => Volatile.Read(ref value);
    public void Increment() => Interlocked.Increment(ref value);
}
sealed class Account
{
    private static long nextId;
    private readonly long id = Interlocked.Increment(ref nextId);
    private readonly object gate = new();
    private decimal balance;

    public Account(decimal initial)
    {
        if (initial < 0) throw new ArgumentOutOfRangeException(nameof(initial));
        balance = initial;
    }
    public decimal Balance { get { lock (gate) return balance; } }

    public bool Transfer(Account target, decimal amount)
    {
        if (ReferenceEquals(this, target) || amount <= 0) return false;
        var first = id < target.id ? this : target;
        var second = ReferenceEquals(first, this) ? target : this;
        lock (first.gate)
            lock (second.gate)
            {
                if (balance < amount || target.balance > decimal.MaxValue - amount)
                    return false;
                balance -= amount;
                target.balance += amount;
                return true;
            }
    }
}
sealed class Limiter(int slots) : IDisposable
{
    private readonly SemaphoreSlim permits = new(slots, slots);

    public async Task RunAsync(Func<CancellationToken, Task> operation,
        CancellationToken ct)
    {
        await permits.WaitAsync(ct);
        try { await operation(ct); }
        finally { permits.Release(); }
    }

    // Owner must await every operation before disposing.
    public void Dispose() => permits.Dispose();
}
sealed class Memo<TKey, TValue>(Func<TKey, TValue> load) where TKey : notnull
{
    private readonly ConcurrentDictionary<TKey, Lazy<TValue>> items = new();

    // Intended for finite, immutable keys. Lazy memoizes failures too.
    public TValue Get(TKey key) => items.GetOrAdd(key, k => new Lazy<TValue>(
        () => load(k), LazyThreadSafetyMode.ExecutionAndPublication)).Value;
}
