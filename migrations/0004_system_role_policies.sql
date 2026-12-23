-- Cloud SQL does not give customers superuser, so a role with BYPASSRLS
-- cannot be created there. Instead of relying on BYPASSRLS, the cross-tenant
-- system role gets explicit permissive policies. Tenant-facing app_api stays
-- restricted to app.tenant_id exactly as before.
ALTER ROLE app_system NOBYPASSRLS;

CREATE POLICY system_access ON contacts             TO app_system USING (true) WITH CHECK (true);
CREATE POLICY system_access ON contact_lists        TO app_system USING (true) WITH CHECK (true);
CREATE POLICY system_access ON contact_list_members TO app_system USING (true) WITH CHECK (true);
CREATE POLICY system_access ON suppressions         TO app_system USING (true) WITH CHECK (true);
CREATE POLICY system_access ON campaigns            TO app_system USING (true) WITH CHECK (true);
CREATE POLICY system_access ON idempotency_keys     TO app_system USING (true) WITH CHECK (true);
CREATE POLICY system_access ON recipients           TO app_system USING (true) WITH CHECK (true);
