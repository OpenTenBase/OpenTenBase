CREATE TABLE IF NOT EXISTS quickstart_items (
    id integer PRIMARY KEY,
    name text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);

INSERT INTO quickstart_items (id, name)
VALUES (1, 'OpenTenBase'), (2, 'Docker Compose')
ON CONFLICT (id) DO NOTHING;
