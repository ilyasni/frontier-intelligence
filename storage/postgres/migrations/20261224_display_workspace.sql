-- Остановить backfill переводов до обновления кода. Один DO откатывается целиком
-- при неизвестном владельце старой записи. Старую дату оставляем для отката.
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_attribute WHERE attrelid = 'workspaces'::regclass
            AND attname = 'dashboard_enabled_at' AND NOT attisdropped
    ) THEN
        ALTER TABLE workspaces ADD COLUMN dashboard_enabled_at TIMESTAMPTZ;
        IF to_regclass('dashboard_metric_epoch') IS NOT NULL THEN
            UPDATE workspaces SET dashboard_enabled_at =
                (SELECT enabled_at FROM dashboard_metric_epoch WHERE id = TRUE);
        END IF;
    END IF;

    IF NOT EXISTS (
        SELECT 1 FROM pg_attribute WHERE attrelid = 'display_title_translations'::regclass
            AND attname = 'workspace_id' AND NOT attisdropped
    ) THEN
        ALTER TABLE display_title_translations ADD COLUMN workspace_id TEXT REFERENCES workspaces(id);
        UPDATE display_title_translations c SET workspace_id = t.workspace_id
            FROM trend_clusters t WHERE c.kind = 'trend' AND c.entity_id = t.id;
        UPDATE display_title_translations c SET workspace_id = e.workspace_id
            FROM emerging_signals e WHERE c.kind = 'emerging' AND c.entity_id = e.id;
        IF EXISTS (SELECT 1 FROM display_title_translations WHERE workspace_id IS NULL) THEN
            RAISE EXCEPTION 'Cannot determine workspace for cached display title';
        END IF;
        ALTER TABLE display_title_translations
            ALTER COLUMN workspace_id SET NOT NULL,
            DROP CONSTRAINT display_title_translations_pkey,
            ADD PRIMARY KEY (workspace_id, kind, entity_id);
    END IF;
END $$;

-- После запуска worker включить учёт для подключённых workspace без старой даты.
-- UPDATE workspaces SET dashboard_enabled_at = NOW()
-- WHERE id IN ('design', 'ai_trends', 'auto_hmi') AND dashboard_enabled_at IS NULL;
