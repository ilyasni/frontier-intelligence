-- Presentation-only Russian titles, invalidated when the source title changes.
CREATE TABLE IF NOT EXISTS display_title_translations (
    workspace_id TEXT NOT NULL REFERENCES workspaces(id),
    kind TEXT NOT NULL CHECK (kind IN ('trend', 'emerging')),
    entity_id TEXT NOT NULL,
    source_title TEXT NOT NULL,
    title_ru TEXT,
    attempted_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    translated_at TIMESTAMPTZ,
    PRIMARY KEY (workspace_id, kind, entity_id)
);
