-- Apply through Supabase migrations in the intended project. Service-role key only.
create extension if not exists pgcrypto;

create table if not exists public.scraped_records (
    id uuid primary key default gen_random_uuid(),
    source_name text not null,
    source_id text not null,
    data jsonb not null,
    content_hash text not null check (content_hash ~ '^[0-9a-f]{64}$'),
    first_seen_at timestamptz not null default now(),
    last_seen_at timestamptz not null default now(),
    created_at timestamptz not null default now(),
    updated_at timestamptz not null default now(),
    is_active boolean not null default true,
    missing_runs integer not null default 0 check (missing_runs >= 0),
    constraint scraped_records_source_identity unique (source_name, source_id)
);
create index if not exists scraped_records_source_active_idx
    on public.scraped_records (source_name, is_active);
create index if not exists scraped_records_data_gin_idx
    on public.scraped_records using gin (data);

create or replace function public.touch_scraped_record_updated_at()
returns trigger language plpgsql set search_path = '' as $$
begin
    if new.content_hash is distinct from old.content_hash then
        new.updated_at := now();
    end if;
    return new;
end;
$$;
drop trigger if exists scraped_records_touch_updated_at on public.scraped_records;
create trigger scraped_records_touch_updated_at before update on public.scraped_records
for each row execute function public.touch_scraped_record_updated_at();

create table if not exists public.sync_runs (
    id uuid primary key default gen_random_uuid(),
    source_name text not null,
    started_at timestamptz not null default now(),
    completed_at timestamptz,
    status text not null check (status in ('running', 'succeeded', 'failed')),
    extracted integer not null default 0,
    inserted integer not null default 0,
    updated integer not null default 0,
    unchanged integer not null default 0,
    flagged_missing integer not null default 0,
    error_message text
);
create index if not exists sync_runs_source_started_idx
    on public.sync_runs (source_name, started_at desc);

create table if not exists public.source_state (
    source_name text primary key,
    last_attempted_sync timestamptz,
    last_successful_sync timestamptz,
    last_successful_checkpoint jsonb not null default '{}'::jsonb,
    configuration jsonb not null default '{}'::jsonb
);

alter table public.scraped_records enable row level security;
alter table public.sync_runs enable row level security;
alter table public.source_state enable row level security;
-- No anon/authenticated policies: only trusted backend service-role access is intended.

create or replace function public.reconcile_scraped_records(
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
    if p_missing_runs < 1 or coalesce(cardinality(p_seen_ids), 0) = 0 then
        raise exception 'reconciliation requires non-empty seen IDs and a positive threshold';
    end if;

    update public.scraped_records
       set last_seen_at = now(), missing_runs = 0, is_active = true
     where source_name = p_source_name and source_id = any(p_seen_ids);

    update public.scraped_records
       set missing_runs = missing_runs + 1,
           is_active = case when missing_runs + 1 >= p_missing_runs then false else is_active end
     where source_name = p_source_name
       and is_active
       and not (source_id = any(p_seen_ids));
    get diagnostics changed_count = row_count;
    return changed_count;
end;
$$;
revoke all on function public.reconcile_scraped_records(text, text[], integer) from public, anon, authenticated;
grant execute on function public.reconcile_scraped_records(text, text[], integer) to service_role;
