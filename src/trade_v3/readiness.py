"""Automated Paper-to-Live Readiness Gate evaluator for Trade Engine V3.

Computes real-time pass/fail status against objective promotion criteria so the
operator knows at a glance whether SANDBOX paper trading has satisfied every
engineering, execution, funding, and risk requirement for LIVE deployment.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass
import time
from typing import Any


@dataclass(frozen=True)
class GateCheck:
    key: str
    title: str
    target: str
    current: str
    progress_pct: float  # 0..100
    status: str          # PASS | IN_PROGRESS | FAIL
    note: str = ""


def evaluate_readiness(
    *,
    environment: str,
    stats: dict[str, Any],
    open_positions: int,
    native_stops_count: int | None,
    current_drawdown_pct: float,
    max_drawdown_pct: float,
    now_ms: int | None = None,
) -> dict[str, Any]:
    now = now_ms or int(time.time() * 1000)

    # Targets for Stage 0 (SANDBOX Paper) -> Stage 1 (Canary Live)
    target_days = 14.0
    carry_h = int(stats.get("carry_rebal_hours", 48) or 48)
    tsmom_h = int(stats.get("tsmom_rebal_hours", 48) or 48)
    target_carry_cycles = max(1, int(round(target_days * 24.0 / carry_h)))
    target_tsmom_cycles = max(1, int(round(target_days * 24.0 / tsmom_h)))
    carry_since_ms = int(stats.get("carry_gate_since_ms", 0) or 0)
    tsmom_since_ms = int(stats.get("tsmom_gate_since_ms", 0) or 0)
    min_fill_rate = 0.98
    max_allowed_dd = 25.0  # Paper max DD guard (well below 2.5y backtest worst -27%)

    first_ts = stats.get("first_equity_ts_ms")
    elapsed_days = max(0.0, (now - first_ts) / 86_400_000.0) if first_ts else 0.0
    carry_cycles = int(stats.get("carry_updates", 0))
    tsmom_cycles = int(stats.get("tsmom_updates", 0))

    # Exclude the initial one-time pre-fix failure (code -4005 before MARKET_LOT_SIZE chunking)
    total_orders = int(stats.get("orders_total_since_clean", stats.get("orders_total", 0)))
    failed_orders = int(stats.get("orders_failed_since_clean", stats.get("orders_failed", 0)))
    fill_rate = (total_orders - failed_orders) / total_orders if total_orders > 0 else 1.0

    # Realized wallet delta (captures cumulative funding + closed PnL)
    first_wallet = float(stats.get("first_wallet_balance", 0.0) or 0.0)
    latest_wallet = float(stats.get("latest_wallet_balance", 0.0) or 0.0)
    wallet_delta = latest_wallet - first_wallet if first_wallet > 0 else 0.0

    first_equity = float(stats.get("first_margin_balance", 0.0) or 0.0)
    latest_equity = float(stats.get("latest_margin_balance", 0.0) or 0.0)
    paper_ret_pct = ((latest_equity / first_equity) - 1.0) * 100.0 if first_equity > 0 else 0.0

    checks: list[GateCheck] = []

    # 1. Paper runtime duration
    checks.append(
        GateCheck(
            key="duration",
            title="纸面连续运行时长",
            target=f"≥ {target_days:.0f} 天",
            current=f"{elapsed_days:.2f} 天",
            progress_pct=min(100.0, elapsed_days / target_days * 100.0),
            status="PASS" if elapsed_days >= target_days else "IN_PROGRESS",
            note="需覆盖完整牛熊/震荡微周期与持续无人值守稳定性",
        )
    )

    # 2. Full Carry rebalances completed (under active cadence)
    checks.append(
        GateCheck(
            key="carry_cycles",
            title=f"Carry {carry_h}h 完整调仓次数",
            target=f"≥ {target_carry_cycles} 次",
            current=f"{carry_cycles} 次" + (" (新周期起计)" if carry_since_ms > 0 else ""),
            progress_pct=min(100.0, carry_cycles / target_carry_cycles * 100.0),
            status="PASS" if carry_cycles >= target_carry_cycles else "IN_PROGRESS",
            note="验证排名滞后缓冲（进5出12）换仓与低换手逻辑",
        )
    )

    # 3. TSMOM updates completed (under active cadence)
    checks.append(
        GateCheck(
            key="tsmom_cycles",
            title=f"TSMOM {tsmom_h}h 趋势更新次数",
            target=f"≥ {target_tsmom_cycles} 次",
            current=f"{tsmom_cycles} 次" + (" (新周期起计)" if tsmom_since_ms > 0 else ""),
            progress_pct=min(100.0, tsmom_cycles / target_tsmom_cycles * 100.0),
            status="PASS" if tsmom_cycles >= target_tsmom_cycles else "IN_PROGRESS",
            note="仅统计当前周期生效后的更新，避免旧周期历史次数误触发 PASS",
        )
    )

    # 4. Execution reliability
    exec_ok = total_orders >= 10 and fill_rate >= min_fill_rate
    checks.append(
        GateCheck(
            key="execution",
            title="下单执行成功率",
            target=f"≥ {min_fill_rate * 100:.0f}%",
            current=f"{fill_rate * 100:.1f}% ({total_orders - failed_orders}/{total_orders})",
            progress_pct=100.0 if exec_ok else (fill_rate * 100.0 if total_orders > 0 else 0.0),
            status="PASS" if exec_ok else ("FAIL" if total_orders >= 10 and fill_rate < min_fill_rate else "IN_PROGRESS"),
            note="排除历史修复前单次旧错；要求无滑点拒单、拆单稳定",
        )
    )

    # 5. Native catastrophic stop coverage
    if native_stops_count is None:
        stop_status = "IN_PROGRESS"
        stop_cur = f"持仓 {open_positions} (待同步)"
        stop_prog = 0.0
    else:
        covered = open_positions == 0 or native_stops_count >= open_positions
        stop_status = "PASS" if covered else "FAIL"
        stop_cur = f"{native_stops_count}/{open_positions} 仓位已保护"
        stop_prog = 100.0 if covered else (native_stops_count / max(1, open_positions) * 100.0)
    checks.append(
        GateCheck(
            key="native_stops",
            title="交易所原生止损覆盖率",
            target="100%",
            current=stop_cur,
            progress_pct=stop_prog,
            status=stop_status,
            note="所有在持仓位必须挂有 18% 原生 STOP_MARKET 防插针保护",
        )
    )

    # 6. Drawdown discipline during paper run
    dd_ok = max_drawdown_pct < max_allowed_dd
    checks.append(
        GateCheck(
            key="drawdown",
            title="纸面最大回撤约束",
            target=f"< {max_allowed_dd:.0f}%",
            current=f"最大 -{max_drawdown_pct:.2f}% (当前 -{current_drawdown_pct:.2f}%)",
            progress_pct=100.0 if dd_ok else 0.0,
            status="PASS" if dd_ok else "FAIL",
            note="若纸面期即突破 -25% 需复盘归因后再放行",
        )
    )

    # 7. Realized net funding carry sanity (FUNDING_FEE + COMMISSION > 0)
    # Decoupled from short-term TSMOM realized whipsaws so the gate accurately verifies
    # that Carry funding genuinely covers execution fees.
    has_income_breakdown = "funding_fee_total" in stats
    funding_fee_total = float(stats.get("funding_fee_total", 0.0) or 0.0)
    commission_total = float(stats.get("commission_total", 0.0) or 0.0)
    net_carry = (
        float(stats.get("net_carry_usdt", funding_fee_total + commission_total))
        if has_income_breakdown
        else wallet_delta
    )
    if elapsed_days >= 7.0 and net_carry > 0:
        funding_status = "PASS"
    elif elapsed_days >= 7.0 and net_carry <= 0:
        funding_status = "FAIL"
    else:
        funding_status = "IN_PROGRESS"
    cur_carry_str = (
        f"{net_carry:+.2f} USDT (资金费 {funding_fee_total:+.2f} / 手续费 {commission_total:.2f})"
        if has_income_breakdown
        else f"{wallet_delta:+.2f} USDT (净值 {paper_ret_pct:+.2f}%)"
    )
    checks.append(
        GateCheck(
            key="funding_carry",
            title="净资金费率 Carry 贡献",
            target="> 0 USDT (≥7天观测)",
            current=cur_carry_str,
            progress_pct=100.0 if funding_status == "PASS" else (min(95.0, elapsed_days / 7.0 * 100.0) if net_carry > 0 else 10.0),
            status=funding_status,
            note="验证 Carry 端收到的资金费持续覆盖全部交易手续费（不受 TSMOM 平仓波动干扰）",
        )
    )

    passed = sum(1 for c in checks if c.status == "PASS")
    failed = sum(1 for c in checks if c.status == "FAIL")
    ready_for_canary = (passed == len(checks)) and failed == 0

    if environment == "LIVE":
        stage_label = "STAGE_LIVE (实盘运行中)"
    elif ready_for_canary:
        stage_label = "READY_FOR_STAGE_1 (可切换实盘半仓灰度)"
    elif failed > 0:
        stage_label = "BLOCKED (存在未达标项，需排查)"
    else:
        stage_label = "STAGE_0_PAPER (模拟盘积累验证中)"

    return {
        "stage": stage_label,
        "ready_for_live": ready_for_canary,
        "passed_count": passed,
        "total_checks": len(checks),
        "elapsed_days": round(elapsed_days, 2),
        "paper_return_pct": round(paper_ret_pct, 2),
        "wallet_delta_usdt": round(wallet_delta, 2),
        "checks": [asdict(c) for c in checks],
    }
