using Microsoft.EntityFrameworkCore.Migrations;

#nullable disable

namespace HookGate.Infrastructure.Persistence.Migrations
{
    /// <inheritdoc />
    public partial class RenameIncomingTablesToWebhooks : Migration
    {
        /// <inheritdoc />
        protected override void Up(MigrationBuilder migrationBuilder)
        {
            // Monthly partitions and their indexes are created at run time, so they are renamed by prefix. Index
            // names share a namespace with tables: an index left as deliveries_y…_pkey would collide with the
            // outgoing deliveries table that takes the old name.
            migrationBuilder.Sql(RenameByPrefix(("deliveries", "webhooks"), ("delivery_keys", "webhook_keys")));
        }

        /// <inheritdoc />
        protected override void Down(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.Sql(RenameByPrefix(("webhooks", "deliveries"), ("webhook_keys", "delivery_keys")));
        }

        private static string RenameByPrefix(params (string From, string To)[] prefixes)
        {
            var renames = string.Join(
                "\n",
                prefixes.Select(prefix => $"""
                    FOR relation IN
                        SELECT c.relname, c.relkind FROM pg_class c
                        WHERE c.relnamespace = current_schema()::regnamespace
                          AND c.relkind IN ('r', 'p', 'i', 'I')
                          AND (c.relname = '{prefix.From}' OR c.relname LIKE '{prefix.From}\_%')
                    LOOP
                        EXECUTE format(
                            'ALTER %s %I RENAME TO %I',
                            CASE WHEN relation.relkind IN ('i', 'I') THEN 'INDEX' ELSE 'TABLE' END,
                            relation.relname,
                            '{prefix.To}' || substr(relation.relname, {prefix.From.Length + 1}));
                    END LOOP;
                    """));

            return $"""
                DO $$
                DECLARE
                    relation record;
                BEGIN
                {renames}
                END $$;
                """;
        }
    }
}
