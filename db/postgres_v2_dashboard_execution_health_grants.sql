-- SELECT on safe summaries only. No raw state/history/route token access.
GRANT SELECT ON trade_v2.v2_execution_route_dashboard,
  trade_v2.v2_execution_strategy_dashboard,
  trade_v2.v2_execution_management_dashboard,
  trade_v2.v2_execution_intent_dashboard TO tradev2dash;
