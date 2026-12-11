CREATE TABLE moderation_results (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    item_id bigint REFERENCES items(id) ON DELETE SET NULL,
    status text NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'completed', 'failed')),
    is_violation boolean,
    error_message text,
    created_at timestamptz NOT NULL DEFAULT now(),
    processed_at timestamptz,
    CHECK (
        (status = 'pending' AND processed_at IS NULL AND is_violation IS NULL AND error_message IS NULL)
        OR (status = 'completed' AND processed_at IS NOT NULL AND is_violation IS NOT NULL AND error_message IS NULL)
        OR (status = 'failed' AND processed_at IS NOT NULL AND is_violation IS NULL AND error_message IS NOT NULL)
    )
);

CREATE INDEX moderation_results_item_idx ON moderation_results (item_id);

CREATE TABLE outbox (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_id uuid NOT NULL UNIQUE,
    topic text NOT NULL,
    key text NOT NULL,
    payload jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    published_at timestamptz
);

CREATE INDEX outbox_unpublished_idx ON outbox (id) WHERE published_at IS NULL;

CREATE TABLE processed_events (
    event_id uuid PRIMARY KEY,
    processed_at timestamptz NOT NULL DEFAULT now()
);
