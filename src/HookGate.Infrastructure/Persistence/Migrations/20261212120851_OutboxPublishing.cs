using System;
using Microsoft.EntityFrameworkCore.Migrations;

#nullable disable

namespace HookGate.Infrastructure.Persistence.Migrations
{
    /// <inheritdoc />
    public partial class OutboxPublishing : Migration
    {
        /// <inheritdoc />
        protected override void Up(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.DropIndex(
                name: "outbox_unpublished_idx",
                table: "outbox");

            migrationBuilder.AddColumn<string>(
                name: "traceparent",
                table: "outbox",
                type: "character varying(55)",
                maxLength: 55,
                nullable: true);

            migrationBuilder.AddColumn<int>(
                name: "body_bytes",
                table: "outbox",
                type: "integer",
                nullable: false,
                defaultValue: 0);

            migrationBuilder.AddColumn<DateTimeOffset>(
                name: "available_at",
                table: "outbox",
                type: "timestamp with time zone",
                nullable: true);

            migrationBuilder.AddColumn<Guid>(
                name: "claim_token",
                table: "outbox",
                type: "uuid",
                nullable: true);

            migrationBuilder.AddColumn<int>(
                name: "attempts",
                table: "outbox",
                type: "integer",
                nullable: false,
                defaultValue: 0);

            migrationBuilder.AddColumn<DateTimeOffset>(
                name: "parked_at",
                table: "outbox",
                type: "timestamp with time zone",
                nullable: true);

            migrationBuilder.AddColumn<string>(
                name: "last_error",
                table: "outbox",
                type: "character varying(500)",
                maxLength: 500,
                nullable: true);

            // Rows written before this migration are due at once. Their body size stays 0, which only lets more of
            // them into one pass.
            migrationBuilder.Sql("UPDATE outbox SET available_at = created_at");

            migrationBuilder.AlterColumn<DateTimeOffset>(
                name: "available_at",
                table: "outbox",
                type: "timestamp with time zone",
                nullable: false,
                oldClrType: typeof(DateTimeOffset),
                oldType: "timestamp with time zone",
                oldNullable: true);

            migrationBuilder.CreateIndex(
                name: "outbox_due_idx",
                table: "outbox",
                columns: new[] { "available_at", "id" },
                filter: "published_at IS NULL AND parked_at IS NULL");

            // One wake-up per inserting transaction: PostgreSQL folds identical notifications of a transaction into one,
            // and the publisher reads everything that is due whatever woke it.
            migrationBuilder.Sql(
                """
                CREATE FUNCTION outbox_notify() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN
                    PERFORM pg_notify('outbox', '');
                    RETURN NULL;
                END
                $$;

                CREATE TRIGGER outbox_notify AFTER INSERT ON outbox FOR EACH STATEMENT EXECUTE FUNCTION outbox_notify();
                """);
        }

        /// <inheritdoc />
        protected override void Down(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.Sql("DROP TRIGGER outbox_notify ON outbox; DROP FUNCTION outbox_notify();");

            migrationBuilder.DropIndex(
                name: "outbox_due_idx",
                table: "outbox");

            migrationBuilder.DropColumn(name: "last_error", table: "outbox");
            migrationBuilder.DropColumn(name: "parked_at", table: "outbox");
            migrationBuilder.DropColumn(name: "attempts", table: "outbox");
            migrationBuilder.DropColumn(name: "claim_token", table: "outbox");
            migrationBuilder.DropColumn(name: "available_at", table: "outbox");
            migrationBuilder.DropColumn(name: "body_bytes", table: "outbox");
            migrationBuilder.DropColumn(name: "traceparent", table: "outbox");

            migrationBuilder.CreateIndex(
                name: "outbox_unpublished_idx",
                table: "outbox",
                column: "id",
                filter: "published_at IS NULL");
        }
    }
}
