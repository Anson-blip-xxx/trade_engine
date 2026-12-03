GRANT SELECT ON trade_v2.v2_strategy_deployment_dashboard TO tradev2dash;
GRANT SELECT (consumer,signal_id,attempts,error_code,lease_until)
  ON trade_v2.v2_strategy_tasks TO tradev2dash;
GRANT SELECT (consumer,signal_id)
  ON trade_v2.v2_strategy_entry_candidates TO tradev2dash;
