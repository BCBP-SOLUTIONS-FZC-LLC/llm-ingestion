-- LLD 8.4 step 5 (A6.4): the erase worker marks a tenant `purged` when the erase is verified.
-- It may not UPDATE `tenant_registry` (the consumers are its only writers, 0011), and that table has
-- no row security, so a plain UPDATE grant would let the worker role flip any tenant's status. This
-- function does the one allowed move, `purging` to `purged`, and only for the tenant whose id is
-- bound in this transaction (RLS-1), so a worker cannot name another one.
SET ROLE ing_owner;
CREATE FUNCTION ingestion.mark_tenant_purged(p_tenant uuid) RETURNS boolean
  LANGUAGE plpgsql SECURITY DEFINER SET search_path = ingestion, pg_temp AS $$
BEGIN
  IF p_tenant IS DISTINCT FROM NULLIF(current_setting('app.tenant_id', true), '')::uuid THEN
    RETURN false;
  END IF;
  UPDATE ingestion.tenant_registry SET status = 'purged', changed_at = now()
   WHERE tenant_id = p_tenant AND status = 'purging';
  RETURN FOUND;
END $$;
REVOKE ALL ON FUNCTION ingestion.mark_tenant_purged(uuid) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION ingestion.mark_tenant_purged(uuid) TO ing_activity;
RESET ROLE;
