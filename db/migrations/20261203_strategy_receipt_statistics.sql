-- Metadata only: no trading/receipt history is removed or rewritten.
-- Defaults wait for ~10% of this accumulated history before learning a newly
-- activated consumer. Keep automatic statistics independent of history size.
-- Apply with the operator's short lock/statement bounds. Initial ANALYZE is a
-- separate bounded operational step, not an unbounded migration transaction.
ALTER TABLE v2_signal_receipts SET (
    autovacuum_analyze_scale_factor = 0,
    autovacuum_analyze_threshold = 10000
);
ALTER TABLE v2_signal_receipts ALTER COLUMN consumer SET STATISTICS 1000;
