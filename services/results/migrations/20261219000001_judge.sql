-- Day 10: LLM judges. A judged task makes two model calls; the judge's
-- tokens are kept apart from the model's, so a model's cost and token
-- counts stay what that model used, and the judge's cost is shown on its
-- own (and counted in the run's total).

ALTER TABLE runs
    ADD COLUMN judge_display_name        text,
    ADD COLUMN judge_price_in_micros_per_mtok  bigint NOT NULL DEFAULT 0,
    ADD COLUMN judge_price_out_micros_per_mtok bigint NOT NULL DEFAULT 0;

ALTER TABLE run_models
    ADD COLUMN judge_input_tokens  bigint NOT NULL DEFAULT 0,
    ADD COLUMN judge_output_tokens bigint NOT NULL DEFAULT 0;

ALTER TABLE task_results
    ADD COLUMN judge_input_tokens  integer NOT NULL DEFAULT 0,
    ADD COLUMN judge_output_tokens integer NOT NULL DEFAULT 0;
