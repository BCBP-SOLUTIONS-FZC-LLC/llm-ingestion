-- LLD 3.3, 9.2 (EA-8): the worker role reads the tenant registry (the erase gate and the engine's
-- Gone outcome). Read only: the consumers (ing_app) are the only writers.
GRANT SELECT ON ingestion.tenant_registry TO ing_activity;
