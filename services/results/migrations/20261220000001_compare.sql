-- Day 12: comparing two runs matches their results sample by sample, for
-- one model on each side: (run, model) picks the rows, sample_id joins them.
CREATE INDEX task_results_compare_idx ON task_results (run_id, provider_model_id, sample_id);
