-- Exact distinct-post completion counts become available after one full 24h window.
ALTER TABLE indexing_status ADD COLUMN IF NOT EXISTS last_processed_at TIMESTAMPTZ;
CREATE INDEX IF NOT EXISTS idx_indexing_last_processed
    ON indexing_status(last_processed_at) WHERE last_processed_at IS NOT NULL;

CREATE TABLE IF NOT EXISTS dashboard_metric_epoch (
    id BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (id = TRUE),
    enabled_at TIMESTAMPTZ
);
INSERT INTO dashboard_metric_epoch (id) VALUES (TRUE) ON CONFLICT (id) DO NOTHING;
-- After the worker image is deployed, activate once:
-- UPDATE dashboard_metric_epoch SET enabled_at = NOW() WHERE id = TRUE AND enabled_at IS NULL;
