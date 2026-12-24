-- Who reads an action intent, asked in a list's SQL (docs/AGENT-ACTUATOR.md
-- §8.4, A4.4; `db::readable_sql`).
--
-- `dagron_try_jsonb`: a TEXT value cast to jsonb, or NULL where it does not
-- read, never an error. A decision's approvers are TEXT (a JSON array as the
-- intent path writes it); one row that does not read must not fail every
-- list that asks who reads an intent: there it names no one. The cast is
-- tried in an exception block, as JSON cannot be checked before it is cast,
-- and only what jsonb's input raises for text that does not read is
-- excused: text that is no JSON (`invalid_text_representation`, 22P02), an
-- escape it cannot hold, such as `\u0000` (`untranslatable_character`,
-- 22P05), and a number past numeric's range (`numeric_value_out_of_range`,
-- 22003). Any other failure is the caller's. It is asked of a decision's
-- approvers alone, once a listed marked run.
CREATE OR REPLACE FUNCTION dagron_try_jsonb(t TEXT) RETURNS jsonb
LANGUAGE plpgsql IMMUTABLE AS $$
BEGIN
    RETURN t::jsonb;
EXCEPTION WHEN invalid_text_representation
            OR untranslatable_character
            OR numeric_value_out_of_range THEN
    RETURN NULL;
END
$$;
