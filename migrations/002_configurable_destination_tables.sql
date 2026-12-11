-- Allow each source to reconcile records in its configured public destination table.
-- Destination tables must use the scraped_records column layout and be created first.
drop function if exists public.reconcile_scraped_records(text, text[], integer);

create or replace function public.reconcile_scraped_records(
    p_table_name text,
    p_source_name text,
    p_seen_ids text[],
    p_missing_runs integer default 3
) returns integer
language plpgsql
security definer
set search_path = ''
as $$
declare
    changed_count integer := 0;
begin
    if p_table_name !~ '^[a-z][a-z0-9_]{0,62}$' then
        raise exception 'invalid destination table name';
    end if;
    if to_regclass(format('public.%I', p_table_name)) is null then
        raise exception 'destination table public.% does not exist', p_table_name;
    end if;
    if p_missing_runs < 1 or coalesce(cardinality(p_seen_ids), 0) = 0 then
        raise exception 'reconciliation requires non-empty seen IDs and a positive threshold';
    end if;

    execute format(
        'update public.%I set last_seen_at = now(), missing_runs = 0, is_active = true where source_name = $1 and source_id = any($2)',
        p_table_name
    ) using p_source_name, p_seen_ids;

    execute format(
        'update public.%I set missing_runs = missing_runs + 1, is_active = case when missing_runs + 1 >= $3 then false else is_active end where source_name = $1 and is_active and not (source_id = any($2))',
        p_table_name
    ) using p_source_name, p_seen_ids, p_missing_runs;
    get diagnostics changed_count = row_count;
    return changed_count;
end;
$$;

revoke all on function public.reconcile_scraped_records(text, text, text[], integer) from public, anon, authenticated;
grant execute on function public.reconcile_scraped_records(text, text, text[], integer) to service_role;
