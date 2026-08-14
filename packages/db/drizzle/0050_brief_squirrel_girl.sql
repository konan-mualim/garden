CREATE TABLE "mail_provider_state_mutation" (
	"id" uuid PRIMARY KEY DEFAULT gen_random_uuid() NOT NULL,
	"workspace_id" uuid NOT NULL,
	"sync_account_id" uuid NOT NULL,
	"conversation_id" uuid NOT NULL,
	"member_id" uuid NOT NULL,
	"idempotency_key" text NOT NULL,
	"provider_thread_id" text NOT NULL,
	"add_label_ids" text[] DEFAULT '{}'::text[] NOT NULL,
	"remove_label_ids" text[] DEFAULT '{}'::text[] NOT NULL,
	"read_through_message_id" uuid,
	"status" text DEFAULT 'pending' NOT NULL,
	"failure_code" text,
	"completed_at" timestamp with time zone,
	"created_at" timestamp with time zone DEFAULT now() NOT NULL,
	"updated_at" timestamp with time zone DEFAULT now() NOT NULL,
	CONSTRAINT "mail_provider_state_mutation_workspace_id_unique" UNIQUE("workspace_id","id"),
	CONSTRAINT "mail_provider_state_mutation_status_check" CHECK ("mail_provider_state_mutation"."status" in ('pending', 'completed', 'failed')),
	CONSTRAINT "mail_provider_state_mutation_key_check" CHECK (length(btrim("mail_provider_state_mutation"."idempotency_key")) > 0 and length(btrim("mail_provider_state_mutation"."provider_thread_id")) > 0),
	CONSTRAINT "mail_provider_state_mutation_labels_check" CHECK (("mail_provider_state_mutation"."add_label_ids" <@ array['INBOX', 'UNREAD', 'STARRED']::text[]) and ("mail_provider_state_mutation"."remove_label_ids" <@ array['INBOX', 'UNREAD', 'STARRED']::text[]) and not ("mail_provider_state_mutation"."add_label_ids" && "mail_provider_state_mutation"."remove_label_ids") and (cardinality("mail_provider_state_mutation"."add_label_ids") + cardinality("mail_provider_state_mutation"."remove_label_ids") > 0)),
	CONSTRAINT "mail_provider_state_mutation_completion_check" CHECK (("mail_provider_state_mutation"."status" = 'pending' and "mail_provider_state_mutation"."completed_at" is null and "mail_provider_state_mutation"."failure_code" is null) or ("mail_provider_state_mutation"."status" = 'completed' and "mail_provider_state_mutation"."completed_at" is not null and "mail_provider_state_mutation"."failure_code" is null) or ("mail_provider_state_mutation"."status" = 'failed' and "mail_provider_state_mutation"."completed_at" is not null and "mail_provider_state_mutation"."failure_code" is not null))
);
--> statement-breakpoint
ALTER TABLE "mail_delivery_attempt" ADD COLUMN "provider_submission_id" text;--> statement-breakpoint
ALTER TABLE "mail_provider_state_mutation" ADD CONSTRAINT "mail_provider_state_mutation_workspace_id_organization_id_fk" FOREIGN KEY ("workspace_id") REFERENCES "public"."organization"("id") ON DELETE no action ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "mail_provider_state_mutation" ADD CONSTRAINT "mail_provider_state_mutation_sync_account_id_mail_sync_account_id_fk" FOREIGN KEY ("sync_account_id") REFERENCES "public"."mail_sync_account"("id") ON DELETE no action ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "mail_provider_state_mutation" ADD CONSTRAINT "mail_provider_state_mutation_conversation_id_mail_conversation_id_fk" FOREIGN KEY ("conversation_id") REFERENCES "public"."mail_conversation"("id") ON DELETE no action ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "mail_provider_state_mutation" ADD CONSTRAINT "mail_provider_state_mutation_member_id_member_id_fk" FOREIGN KEY ("member_id") REFERENCES "public"."member"("id") ON DELETE no action ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "mail_provider_state_mutation" ADD CONSTRAINT "mail_provider_state_mutation_read_through_message_id_mail_message_id_fk" FOREIGN KEY ("read_through_message_id") REFERENCES "public"."mail_message"("id") ON DELETE no action ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "mail_provider_state_mutation" ADD CONSTRAINT "mail_provider_state_mutation_workspace_account_fk" FOREIGN KEY ("workspace_id","sync_account_id") REFERENCES "public"."mail_sync_account"("workspace_id","id") ON DELETE no action ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "mail_provider_state_mutation" ADD CONSTRAINT "mail_provider_state_mutation_workspace_conversation_fk" FOREIGN KEY ("workspace_id","conversation_id") REFERENCES "public"."mail_conversation"("workspace_id","id") ON DELETE no action ON UPDATE no action;--> statement-breakpoint
CREATE UNIQUE INDEX "mail_provider_state_mutation_idempotency_unique" ON "mail_provider_state_mutation" USING btree ("workspace_id","idempotency_key");--> statement-breakpoint
CREATE INDEX "mail_provider_state_mutation_pending_idx" ON "mail_provider_state_mutation" USING btree ("workspace_id","member_id","created_at") WHERE "mail_provider_state_mutation"."status" = 'pending';--> statement-breakpoint
CREATE UNIQUE INDEX "mail_provider_state_mutation_active_unique" ON "mail_provider_state_mutation" USING btree ("workspace_id","conversation_id","member_id") WHERE "mail_provider_state_mutation"."status" = 'pending';