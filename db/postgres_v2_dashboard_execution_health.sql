-- Optional diagnostic views. Install with the schema owner's search_path.
-- All joins are queried by current route / state PK; no history election.
-- No credential, worker token, configuration or unrestricted payload is exposed.
CREATE OR REPLACE VIEW v2_execution_route_dashboard WITH (security_barrier=true) AS
SELECT r.tenant_id,r.environment,r.target_registry::text AS registry_id,
  a.account_id,r.epoch,r.phase,r.blockers,r.binding_version,
  (r.worker_token IS NOT NULL) AS worker_present,
  (a.version=r.binding_version AND NOT EXISTS (
    SELECT 1 FROM v2_account_retirements x
    WHERE (x.tenant_id,x.registry_id)=(r.tenant_id,r.target_registry))) AS binding_current
FROM v2_execution_routes r JOIN v2_tenant_accounts a
  ON (a.tenant_id,a.registry_id)=(r.tenant_id,r.target_registry)
WHERE r.environment='SANDBOX' AND a.environment='SANDBOX'
  AND a.exchange='BINANCE' AND a.product='FUTURES';

CREATE OR REPLACE VIEW v2_execution_strategy_dashboard WITH (security_barrier=true) AS
SELECT b.state_id,b.scope,b.version,
  b.payload->'binding'->'scope' AS account_scope,
  b.payload->'binding'->>'instance_id' AS instance_id,
  b.payload->'binding'->'generation' AS generation,
  b.payload->'binding'->>'mode' AS mode,
  b.payload->>'binding_digest' AS binding_digest,
  extract(epoch FROM h.created_at)*1000 AS published_at_ms,
  (h.payload=b.payload AND NOT h.deleted AND h.expected_version=b.version-1
    AND h.reason='STRATEGY_DEPLOYMENT_PUBLISHED') AS history_matches
FROM v2_business_state b
LEFT JOIN v2_state_history h ON (h.state_id,h.version)=(b.state_id,b.version)
WHERE NOT b.deleted AND b.scope->>'namespace'='strategy-deployment-v1'
  AND b.scope->>'environment'='SANDBOX' AND b.scope->>'exchange'='BINANCE'
  AND b.scope->>'product'='FUTURES'
  AND b.payload->>'schema'='strategy-deployment-v1';

CREATE OR REPLACE VIEW v2_execution_management_dashboard WITH (security_barrier=true) AS
SELECT r.tenant_id,r.environment,r.epoch,r.target_registry::text AS registry_id,
  a.account_id,b.state_id,b.scope,b.version,
  b.payload->>'schema' AS schema,b.payload->'account_scope' AS account_scope,
  b.payload->>'status' AS cycle_status,
  b.payload->'started_at_ms' AS started_at_ms,
  b.payload->'finished_at_ms' AS finished_at_ms,
  b.payload->'execution_authorized' AS diagnostic_execution_authorized,
  b.payload->'entry_dispatch_enabled' AS entry_dispatch_enabled,
  jsonb_build_object(
    'recovery',jsonb_build_object('status',b.payload#>'{phases,recovery,status}',
      'started_at_ms',b.payload#>'{phases,recovery,started_at_ms}',
      'finished_at_ms',b.payload#>'{phases,recovery,finished_at_ms}'),
    'protection',jsonb_build_object('status',b.payload#>'{phases,protection,status}',
      'started_at_ms',b.payload#>'{phases,protection,started_at_ms}',
      'finished_at_ms',b.payload#>'{phases,protection,finished_at_ms}'),
    'exits',jsonb_build_object('status',b.payload#>'{phases,exits,status}',
      'started_at_ms',b.payload#>'{phases,exits,started_at_ms}',
      'finished_at_ms',b.payload#>'{phases,exits,finished_at_ms}')) AS phases,
  (jsonb_typeof(b.payload->'phases')='object'
    AND (b.payload->'phases')-ARRAY['recovery','protection','exits']='{}'::jsonb
    AND (b.payload->>'status'<>'CLEAR' OR (
      (b.payload#>'{phases,recovery}')-ARRAY['status','started_at_ms','finished_at_ms']='{}'::jsonb
      AND (b.payload#>'{phases,protection}')-ARRAY['status','started_at_ms','finished_at_ms']='{}'::jsonb
      AND (b.payload#>'{phases,exits}')-ARRAY['status','started_at_ms','finished_at_ms']='{}'::jsonb)))
    AS phase_shape_valid,
  (h.payload=b.payload AND NOT h.deleted AND h.expected_version=b.version-1
    AND h.reason='TESTNET_TRADING_DAEMON_CYCLE') AS history_matches,
  -- Canonical ManagementBinding JSON has a fixed sorted key order. Enrolled
  -- account IDs are ASCII; unsupported Unicode safely yields no match rather
  -- than guessing at Python ensure_ascii's encoding. The token stays in SQL.
  (a.account_id ~ '^[ -~]+$' AND r.worker_token IS NOT NULL
    AND b.payload->>'binding_digest'=encode(sha256(convert_to(
      '{"binding_version":'||r.binding_version::text||',"epoch":'||r.epoch::text||
      ',"registry_id":'||to_json(r.target_registry::text)::text||
      ',"scope":{"account_id":'||to_json(a.account_id)::text||
      ',"environment":"SANDBOX","exchange":"BINANCE","product":"FUTURES"}'||
      ',"tenant_id":'||to_json(r.tenant_id::text)::text||
      ',"worker_token":'||to_json(r.worker_token::text)::text||'}','UTF8')),'hex'))
    AS binding_matches
FROM v2_business_state b
JOIN v2_tenant_accounts a ON a.account_id=b.scope->>'account_id'
  AND a.environment='SANDBOX' AND a.exchange='BINANCE' AND a.product='FUTURES'
JOIN v2_execution_routes r ON (r.tenant_id,r.target_registry)=(a.tenant_id,a.registry_id)
  AND r.environment='SANDBOX'
LEFT JOIN v2_state_history h ON (h.state_id,h.version)=(b.state_id,b.version)
WHERE NOT b.deleted AND b.scope->>'namespace'='testnet-trading-daemon-v1'
  AND b.scope->>'key'='management-latest' AND b.scope->>'environment'='SANDBOX'
  AND b.scope->>'exchange'='BINANCE' AND b.scope->>'product'='FUTURES';

CREATE OR REPLACE VIEW v2_execution_intent_dashboard WITH (security_barrier=true) AS
SELECT i.intent_id,i.signal_id,i.account_id,i.producer,
  e.snapshot->'strategy_deployment'->>'binding_digest' AS binding_digest
FROM v2_trade_intents i JOIN v2_decision_evidence e ON e.evidence_ref=i.evidence_ref
WHERE i.exchange='BINANCE' AND i.environment='SANDBOX' AND i.product='FUTURES';
