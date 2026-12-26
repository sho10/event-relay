CREATE TABLE subscriptions(id uuid PRIMARY KEY, url text NOT NULL, event_type text NOT NULL, secret text NOT NULL);
CREATE TABLE events(id uuid PRIMARY KEY, event_type text NOT NULL, payload jsonb NOT NULL, created_at timestamptz DEFAULT now());
CREATE TABLE deliveries(id uuid PRIMARY KEY, event_id uuid REFERENCES events, subscription_id uuid REFERENCES subscriptions, status text NOT NULL DEFAULT 'pending', attempts int NOT NULL DEFAULT 0, next_at timestamptz NOT NULL DEFAULT now(), lease_until timestamptz, last_error text, created_at timestamptz DEFAULT now(), UNIQUE(event_id,subscription_id));
CREATE INDEX delivery_due ON deliveries(next_at) WHERE status IN ('pending','retrying','processing');
CREATE TABLE outbox(id bigserial PRIMARY KEY, delivery_id uuid REFERENCES deliveries, published_at timestamptz, traceparent text, tracestate text, created_at timestamptz NOT NULL DEFAULT statement_timestamp());
CREATE INDEX outbox_unpublished ON outbox(id) INCLUDE (created_at) WHERE published_at IS NULL;
