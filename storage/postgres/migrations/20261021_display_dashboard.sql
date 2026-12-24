-- Exact distinct-post completion counts become available after one full 24h window.
ALTER TABLE indexing_status ADD COLUMN IF NOT EXISTS last_processed_at TIMESTAMPTZ;
CREATE INDEX IF NOT EXISTS idx_indexing_last_processed
    ON indexing_status(last_processed_at) WHERE last_processed_at IS NOT NULL;

-- Начало полного окна учёта по workspace задаёт 20261224_display_workspace.sql.
