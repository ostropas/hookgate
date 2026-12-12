using System;
using Microsoft.EntityFrameworkCore.Migrations;
using Npgsql.EntityFrameworkCore.PostgreSQL.Metadata;

#nullable disable

namespace HookGate.Infrastructure.Persistence.Migrations
{
    /// <inheritdoc />
    public partial class DeliverySchema : Migration
    {
        /// <inheritdoc />
        protected override void Up(MigrationBuilder migrationBuilder)
        {
            // EF Core cannot declare a partitioned table. Both tables are partitioned by the time the event was received,
            // like webhooks, so that retention drops a month of webhooks, deliveries and attempts together.
            migrationBuilder.Sql(
                """
                CREATE TABLE deliveries (
                    id bigint GENERATED ALWAYS AS IDENTITY,
                    event_received_at timestamp with time zone NOT NULL,
                    event_id uuid NOT NULL,
                    subscription_id uuid NOT NULL,
                    tenant_id character varying(63) NOT NULL,
                    provider character varying(32) NOT NULL,
                    status character varying(16) NOT NULL,
                    attempts integer NOT NULL,
                    created_at timestamp with time zone NOT NULL,
                    available_at timestamp with time zone NOT NULL,
                    claim_token uuid,
                    last_status_code integer,
                    last_error character varying(500),
                    completed_at timestamp with time zone,
                    traceparent character varying(55),
                    CONSTRAINT deliveries_pkey PRIMARY KEY (id, event_received_at),
                    CONSTRAINT deliveries_status CHECK (status IN ('pending', 'delivered', 'dead', 'cancelled'))
                ) PARTITION BY RANGE (event_received_at);
                CREATE TABLE deliveries_default PARTITION OF deliveries DEFAULT;

                CREATE TABLE delivery_attempts (
                    delivery_id bigint NOT NULL,
                    event_received_at timestamp with time zone NOT NULL,
                    number integer NOT NULL,
                    started_at timestamp with time zone NOT NULL,
                    duration_ms integer NOT NULL,
                    status_code integer,
                    error character varying(500),
                    CONSTRAINT delivery_attempts_pkey PRIMARY KEY (delivery_id, event_received_at, number)
                ) PARTITION BY RANGE (event_received_at);
                CREATE TABLE delivery_attempts_default PARTITION OF delivery_attempts DEFAULT;
                """);

            migrationBuilder.CreateTable(
                name: "subscriptions",
                columns: table => new
                {
                    id = table.Column<Guid>(type: "uuid", nullable: false, defaultValueSql: "uuidv7()"),
                    tenant_id = table.Column<string>(type: "character varying(63)", maxLength: 63, nullable: false),
                    provider = table.Column<string>(type: "character varying(32)", maxLength: 32, nullable: false),
                    url = table.Column<string>(type: "character varying(2048)", maxLength: 2048, nullable: false),
                    active = table.Column<bool>(type: "boolean", nullable: false),
                    created_at = table.Column<DateTimeOffset>(type: "timestamp with time zone", nullable: false)
                },
                constraints: table =>
                {
                    table.PrimaryKey("subscriptions_pkey", x => x.id);
                    table.CheckConstraint("subscriptions_url_https", "url LIKE 'https://%'");
                });

            migrationBuilder.CreateTable(
                name: "subscription_secrets",
                columns: table => new
                {
                    id = table.Column<long>(type: "bigint", nullable: false)
                        .Annotation("Npgsql:ValueGenerationStrategy", NpgsqlValueGenerationStrategy.IdentityByDefaultColumn),
                    subscription_id = table.Column<Guid>(type: "uuid", nullable: false),
                    secret = table.Column<string>(type: "text", nullable: false),
                    created_at = table.Column<DateTimeOffset>(type: "timestamp with time zone", nullable: false),
                    expires_at = table.Column<DateTimeOffset>(type: "timestamp with time zone", nullable: true)
                },
                constraints: table =>
                {
                    table.PrimaryKey("subscription_secrets_pkey", x => x.id);
                    table.ForeignKey(
                        name: "subscription_secrets_subscription_fkey",
                        column: x => x.subscription_id,
                        principalTable: "subscriptions",
                        principalColumn: "id",
                        onDelete: ReferentialAction.Cascade);
                });

            migrationBuilder.CreateIndex(
                name: "webhook_keys_received_at_idx",
                table: "webhook_keys",
                column: "received_at");

            migrationBuilder.CreateIndex(
                name: "outbox_published_idx",
                table: "outbox",
                column: "published_at",
                filter: "published_at IS NOT NULL");

            migrationBuilder.CreateIndex(
                name: "deliveries_dead_idx",
                table: "deliveries",
                column: "completed_at",
                filter: "status = 'dead'");

            migrationBuilder.CreateIndex(
                name: "deliveries_due_idx",
                table: "deliveries",
                columns: new[] { "available_at", "id" },
                filter: "status = 'pending'");

            migrationBuilder.CreateIndex(
                name: "deliveries_event_subscription_key",
                table: "deliveries",
                columns: new[] { "event_id", "event_received_at", "subscription_id" },
                unique: true);

            migrationBuilder.CreateIndex(
                name: "deliveries_leased_idx",
                table: "deliveries",
                column: "subscription_id",
                filter: "status = 'pending' AND claim_token IS NOT NULL");

            migrationBuilder.CreateIndex(
                name: "deliveries_subscription_due_idx",
                table: "deliveries",
                columns: new[] { "subscription_id", "available_at", "id" },
                filter: "status = 'pending'");

            migrationBuilder.CreateIndex(
                name: "outbox_unpublished_received_idx",
                table: "outbox",
                column: "event_received_at",
                filter: "published_at IS NULL");

            migrationBuilder.CreateIndex(
                name: "subscription_secrets_subscription_idx",
                table: "subscription_secrets",
                column: "subscription_id");

            migrationBuilder.CreateIndex(
                name: "subscriptions_active_idx",
                table: "subscriptions",
                columns: new[] { "tenant_id", "provider" },
                filter: "active");

            migrationBuilder.Sql(
                """
                CREATE FUNCTION deliveries_notify() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN
                    PERFORM pg_notify('deliveries', '');
                    RETURN NULL;
                END
                $$;

                CREATE TRIGGER deliveries_notify AFTER INSERT ON deliveries FOR EACH STATEMENT EXECUTE FUNCTION deliveries_notify();
                """);
        }

        /// <inheritdoc />
        protected override void Down(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.Sql("DROP TRIGGER deliveries_notify ON deliveries; DROP FUNCTION deliveries_notify();");

            migrationBuilder.DropTable(
                name: "deliveries");

            migrationBuilder.DropTable(
                name: "delivery_attempts");

            migrationBuilder.DropTable(
                name: "subscription_secrets");

            migrationBuilder.DropTable(
                name: "subscriptions");

            migrationBuilder.DropIndex(
                name: "webhook_keys_received_at_idx",
                table: "webhook_keys");

            migrationBuilder.DropIndex(
                name: "outbox_published_idx",
                table: "outbox");

            migrationBuilder.DropIndex(
                name: "outbox_unpublished_received_idx",
                table: "outbox");
        }
    }
}
