ALTER TABLE profile_recommendation_runs
  ADD COLUMN IF NOT EXISTS run_kind TEXT NOT NULL DEFAULT 'source';
ALTER TABLE profile_recommendation_runs
  ADD COLUMN IF NOT EXISTS source_run_ids BIGINT[] NOT NULL DEFAULT '{}';
ALTER TABLE profile_recommendation_runs
  ADD COLUMN IF NOT EXISTS missing_sources TEXT[] NOT NULL DEFAULT '{}';

ALTER TABLE profile_recommendation_runs
  DROP CONSTRAINT IF EXISTS profile_recommendation_runs_run_kind_check;
ALTER TABLE profile_recommendation_runs
  ADD CONSTRAINT profile_recommendation_runs_run_kind_check
  CHECK (run_kind IN ('source', 'global'));

CREATE UNIQUE INDEX IF NOT EXISTS profile_recommendation_global_hash_idx
  ON profile_recommendation_runs(user_id, shortlist_hash)
  WHERE run_kind = 'global';
