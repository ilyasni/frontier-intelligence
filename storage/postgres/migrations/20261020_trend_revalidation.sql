-- Allow withdrawn stable trends to retain their PostgreSQL history.
-- Keep the CHECK throughout the transactional ALTER and fail on an unknown schema.
DO $$
DECLARE
    current_check text;
BEGIN
    SELECT pg_get_constraintdef(oid) INTO current_check
    FROM pg_constraint
    WHERE conrelid = 'trend_clusters'::regclass
      AND conname = 'trend_clusters_pipeline_check';

    IF current_check = 'CHECK ((pipeline = ANY (ARRAY[''reactive''::text, ''stable''::text])))' THEN
        ALTER TABLE trend_clusters
            DROP CONSTRAINT trend_clusters_pipeline_check,
            ADD CONSTRAINT trend_clusters_pipeline_check
                CHECK (pipeline IN ('reactive', 'stable', 'retracted'));
    ELSIF current_check = 'CHECK ((pipeline = ANY (ARRAY[''reactive''::text, ''stable''::text, ''retracted''::text])))' THEN
        NULL;
    ELSE
        RAISE EXCEPTION 'Unexpected trend_clusters_pipeline_check definition: %', current_check;
    END IF;
END $$;
