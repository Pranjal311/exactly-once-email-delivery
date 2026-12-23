-- 0002_tenant_isolation.sql
-- Defense in depth for tenant isolation. Application queries always filter by
-- tenant_id, but tenant-facing API requests run as role app_api, which is
-- subject to row-level security: if a query forgets the filter, Postgres still
-- returns zero rows from other tenants. The policy fails closed: when the
-- app.tenant_id setting is missing, no rows match.
--
-- Background components (workers, dispatcher, webhook ingest) are inherently
-- cross-tenant and run as app_system (see 0004: explicit policies, not BYPASSRLS). Local passwords below are
-- for development only; in GCP they come from Secret Manager (see deploy/).

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'app_api') THEN
        CREATE ROLE app_api LOGIN PASSWORD 'app_api';
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'app_system') THEN
        CREATE ROLE app_system LOGIN PASSWORD 'app_system' BYPASSRLS;
    END IF;
END $$;

GRANT USAGE ON SCHEMA public TO app_api, app_system;
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO app_api, app_system;
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO app_api, app_system;
GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA public TO app_api, app_system;

ALTER TABLE contacts             ENABLE ROW LEVEL SECURITY;
ALTER TABLE contact_lists        ENABLE ROW LEVEL SECURITY;
ALTER TABLE contact_list_members ENABLE ROW LEVEL SECURITY;
ALTER TABLE suppressions         ENABLE ROW LEVEL SECURITY;
ALTER TABLE campaigns            ENABLE ROW LEVEL SECURITY;
ALTER TABLE idempotency_keys     ENABLE ROW LEVEL SECURITY;
ALTER TABLE recipients           ENABLE ROW LEVEL SECURITY;

CREATE POLICY tenant_isolation ON contacts             TO app_api USING (tenant_id = current_setting('app.tenant_id', true)) WITH CHECK (tenant_id = current_setting('app.tenant_id', true));
CREATE POLICY tenant_isolation ON contact_lists        TO app_api USING (tenant_id = current_setting('app.tenant_id', true)) WITH CHECK (tenant_id = current_setting('app.tenant_id', true));
CREATE POLICY tenant_isolation ON contact_list_members TO app_api USING (tenant_id = current_setting('app.tenant_id', true)) WITH CHECK (tenant_id = current_setting('app.tenant_id', true));
CREATE POLICY tenant_isolation ON suppressions         TO app_api USING (tenant_id = current_setting('app.tenant_id', true)) WITH CHECK (tenant_id = current_setting('app.tenant_id', true));
CREATE POLICY tenant_isolation ON campaigns            TO app_api USING (tenant_id = current_setting('app.tenant_id', true)) WITH CHECK (tenant_id = current_setting('app.tenant_id', true));
CREATE POLICY tenant_isolation ON idempotency_keys     TO app_api USING (tenant_id = current_setting('app.tenant_id', true)) WITH CHECK (tenant_id = current_setting('app.tenant_id', true));
CREATE POLICY tenant_isolation ON recipients           TO app_api USING (tenant_id = current_setting('app.tenant_id', true)) WITH CHECK (tenant_id = current_setting('app.tenant_id', true));
