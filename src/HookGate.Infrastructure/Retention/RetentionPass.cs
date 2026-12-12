namespace HookGate.Infrastructure.Retention;

public sealed record RetentionPass(bool Ran, IReadOnlyList<string> DroppedPartitions, long DeletedKeys, long DeletedOutboxRows);
