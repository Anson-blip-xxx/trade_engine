-- Exact registered deployment metadata only; no config, credentials or state dump.
CREATE OR REPLACE VIEW v2_strategy_deployment_dashboard WITH (security_barrier=true) AS
SELECT b.state_id,b.scope,b.version,
  b.payload->'binding'->'scope' AS account_scope,
  b.payload->'binding'->>'instance_id' AS instance_id,
  b.payload->'binding'->'generation' AS generation,
  b.payload->'binding'->>'mode' AS mode,
  (h.payload=b.payload AND NOT h.deleted AND h.expected_version=b.version-1
    AND h.reason='STRATEGY_DEPLOYMENT_PUBLISHED') AS history_matches
FROM v2_business_state b
LEFT JOIN v2_state_history h ON h.state_id=b.state_id AND h.version=b.version
WHERE NOT b.deleted AND b.scope->>'namespace'='strategy-deployment-v1'
  AND b.scope->>'environment'='SANDBOX' AND b.scope->>'exchange'='BINANCE'
  AND b.scope->>'product'='FUTURES'
  AND b.payload->>'schema'='strategy-deployment-v1';
