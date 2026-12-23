from __future__ import annotations

import argparse
import json
import math
from pathlib import Path
from typing import Any


def load_bars(path: str) -> list[dict[str, Any]]:
    bars: list[dict[str, Any]] = []
    with open(path, "r", encoding="utf-8") as handle:
        for line_number, line in enumerate(handle, 1):
            if not line.strip():
                continue
            try:
                bar = json.loads(line)
            except json.JSONDecodeError as exc:
                raise ValueError(f"Invalid JSON on line {line_number}") from exc
            required = {"start_ms", "end_ms", "open", "high", "low", "close",
                        "buy_volume", "sell_volume", "delta", "total_volume"}
            missing = required.difference(bar)
            if missing:
                raise ValueError(f"Line {line_number} missing fields: {sorted(missing)}")
            if float(bar["high"]) < max(float(bar["open"]), float(bar["close"]), float(bar["low"])):
                raise ValueError(f"Invalid OHLC high on line {line_number}")
            if float(bar["low"]) > min(float(bar["open"]), float(bar["close"]), float(bar["high"])):
                raise ValueError(f"Invalid OHLC low on line {line_number}")
            bars.append(bar)
    bars.sort(key=lambda item: int(item["start_ms"]))
    for previous, current in zip(bars, bars[1:]):
        if int(current["start_ms"]) <= int(previous["start_ms"]):
            raise ValueError("Bars must have unique, increasing start_ms values")
    return bars


def _safe_ratio(numerator: float, denominator: float) -> float:
    return numerator / denominator if denominator else 0.0


def _features(bars: list[dict[str, Any]], index: int, lookback: int) -> dict[str, float]:
    """Features use only the signal bar and bars that closed before it."""
    current = bars[index]
    history = bars[max(0, index - lookback + 1): index + 1]
    o, h, low, close = (float(current[k]) for k in ("open", "high", "low", "close"))
    candle_range = max(0.0, h - low)
    body = close - o
    upper_wick = h - max(o, close)
    lower_wick = min(o, close) - low
    total = float(current["total_volume"])
    delta = float(current["delta"])
    previous_close = float(bars[index - 1]["close"]) if index else o
    mean_range = sum(float(b["high"]) - float(b["low"]) for b in history) / len(history)
    mean_volume = sum(float(b["total_volume"]) for b in history) / len(history)
    return {
        "candle_range": candle_range,
        "body": body,
        "body_fraction": _safe_ratio(abs(body), candle_range),
        "upper_wick_fraction": _safe_ratio(upper_wick, candle_range),
        "lower_wick_fraction": _safe_ratio(lower_wick, candle_range),
        "close_location": _safe_ratio(close - low, candle_range),
        "delta": delta,
        "delta_fraction": _safe_ratio(delta, total),
        "buy_volume": float(current["buy_volume"]),
        "sell_volume": float(current["sell_volume"]),
        "total_volume": total,
        "trade_count": float(current.get("trade_count", 0)),
        "range_vs_lookback_mean": _safe_ratio(candle_range, mean_range),
        "volume_vs_lookback_mean": _safe_ratio(total, mean_volume),
        "return_from_previous_close": _safe_ratio(close - previous_close, previous_close),
        "lookback_range_mean": mean_range,
        "lookback_delta_sum": sum(float(b["delta"]) for b in history),
        "lookback_volume_sum": sum(float(b["total_volume"]) for b in history),
    }


def _adverse_fill(price: float, side: str, is_entry: bool, half_spread: float, slippage: float) -> float:
    # Long entry and short exit pay up; short entry and long exit sell lower.
    pay_up = (side == "long" and is_entry) or (side == "short" and not is_entry)
    factor = 1.0 + half_spread + slippage if pay_up else 1.0 - half_spread - slippage
    return price * factor


def _simulate_candidate(
    bars: list[dict[str, Any]],
    signal_index: int,
    side: str,
    rr: float,
    horizon: int,
    spread_bps: float,
    slippage_bps: float,
    fee_bps: float,
) -> dict[str, Any] | None:
    entry_index = signal_index + 1
    if entry_index >= len(bars):
        return None
    signal = bars[signal_index]
    entry_bar = bars[entry_index]
    raw_entry = float(entry_bar["open"])
    stop = float(signal["low"] if side == "long" else signal["high"])
    if side == "long" and raw_entry <= stop:
        return None
    if side == "short" and raw_entry >= stop:
        return None
    risk = abs(raw_entry - stop)
    if risk <= 0 or not math.isfinite(risk):
        return None
    target = raw_entry + rr * risk if side == "long" else raw_entry - rr * risk
    half_spread = spread_bps / 20_000.0
    slippage = slippage_bps / 10_000.0
    fee_rate = fee_bps / 10_000.0
    entry_fill = _adverse_fill(raw_entry, side, True, half_spread, slippage)

    last_index = min(len(bars) - 1, entry_index + horizon - 1)
    exit_price: float | None = None
    exit_index: int | None = None
    exit_reason = "time"
    for j in range(entry_index, last_index + 1):
        bar = bars[j]
        high = float(bar["high"])
        low = float(bar["low"])
        if side == "long":
            stop_hit = low <= stop
            target_hit = high >= target
        else:
            stop_hit = high >= stop
            target_hit = low <= target
        # OHLC cannot reveal intrabar ordering. Resolve ambiguous bars against us.
        if stop_hit:
            exit_price, exit_index, exit_reason = stop, j, "stop"
            break
        if target_hit:
            exit_price, exit_index, exit_reason = target, j, "target"
            break
    if exit_price is None:
        exit_price = float(bars[last_index]["close"])
        exit_index = last_index
    exit_fill = _adverse_fill(exit_price, side, False, half_spread, slippage)
    gross_pnl = (exit_fill - entry_fill) if side == "long" else (entry_fill - exit_fill)
    fees = (abs(entry_fill) + abs(exit_fill)) * fee_rate
    net_pnl = gross_pnl - fees
    net_r = net_pnl / risk
    return {
        "side": side,
        "signal_index": signal_index,
        "signal_time_ms": int(signal["end_ms"]),
        "entry_time_ms": int(entry_bar["start_ms"]),
        "exit_time_ms": int(bars[exit_index]["end_ms"]),
        "raw_entry": raw_entry,
        "entry_fill": entry_fill,
        "stop": stop,
        "target": target,
        "exit_price": exit_price,
        "exit_fill": exit_fill,
        "exit_reason": exit_reason,
        "gross_pnl_per_unit": gross_pnl,
        "fees_per_unit": fees,
        "net_pnl_per_unit": net_pnl,
        "risk_per_unit": risk,
        "net_r": net_r,
        "bars_held": exit_index - entry_index + 1,
    }


def _metrics(trades: list[dict[str, Any]]) -> dict[str, Any]:
    if not trades:
        return {"trades": 0, "wins": 0, "losses": 0, "win_rate": 0.0,
                "expectancy_r": 0.0, "profit_factor": 0.0, "candidate_sequence_drawdown_r": 0.0}
    returns = [float(t["net_r"]) for t in trades]
    wins = [x for x in returns if x > 0]
    losses = [x for x in returns if x < 0]
    gross_win = sum(wins)
    gross_loss = abs(sum(losses))
    equity = peak = drawdown = 0.0
    for value in returns:
        equity += value
        peak = max(peak, equity)
        drawdown = max(drawdown, peak - equity)
    return {
        "trades": len(trades),
        "wins": len(wins),
        "losses": len(losses),
        "breakeven": len(returns) - len(wins) - len(losses),
        "win_rate": len(wins) / len(trades),
        "expectancy_r": sum(returns) / len(returns),
        "profit_factor": gross_win / gross_loss if gross_loss else (None if gross_win else 0.0),
        "candidate_sequence_drawdown_r": drawdown,
        "average_win_r": sum(wins) / len(wins) if wins else 0.0,
        "average_loss_r": sum(losses) / len(losses) if losses else 0.0,
    }


def discover_candidates(
    bars: list[dict[str, Any]],
    rr: float = 3.0,
    horizon: int = 20,
    lookback: int = 20,
    train_fraction: float = 0.70,
    spread_bps: float = 2.0,
    slippage_bps: float = 1.0,
    fee_bps: float = 0.0,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Create an unbiased two-sided candidate dataset; this does not select a strategy.

    A candidate is generated for each completed bar and both directions. Entry is
    next-bar open; stop is the signal bar extreme; target is fixed at RR * risk.
    The chronological training segment excludes labels whose outcome horizon
    would cross into the test segment.
    """
    if rr <= 0 or horizon < 1 or lookback < 1:
        raise ValueError("rr, horizon and lookback must be positive")
    if not 0.1 <= train_fraction <= 0.9:
        raise ValueError("train_fraction must be between 0.1 and 0.9")
    if min(spread_bps, slippage_bps, fee_bps) < 0:
        raise ValueError("cost assumptions cannot be negative")
    if spread_bps / 2.0 + slippage_bps >= 10_000:
        raise ValueError("spread and slippage assumptions produce a non-positive fill price")
    split_index = max(1, min(len(bars) - 1, int(len(bars) * train_fraction)))
    records: list[dict[str, Any]] = []
    for i in range(lookback - 1, len(bars) - 1):
        segment = "train" if i < split_index else "test"
        # Keep training labels entirely inside training data.
        if segment == "train" and i + horizon >= split_index:
            continue
        features = _features(bars, i, lookback)
        for side in ("long", "short"):
            outcome = _simulate_candidate(
                bars, i, side, rr, horizon, spread_bps, slippage_bps, fee_bps
            )
            if outcome is None:
                continue
            records.append({
                "segment": segment,
                "features": features,
                "outcome": outcome,
            })
    summary = {
        "bars": len(bars),
        "split_index": split_index,
        "train_fraction": train_fraction,
        "candidate_count": len(records),
        "train": _metrics([r["outcome"] for r in records if r["segment"] == "train"]),
        "test": _metrics([r["outcome"] for r in records if r["segment"] == "test"]),
        "methodology": {
            "candidate_generation": "every eligible closed bar, both long and short",
            "entry": "next bar open",
            "stop": "signal bar low for long; signal bar high for short",
            "target": f"{rr}:1 reward-to-risk",
            "ambiguous_intrabar_order": "stop first (conservative)",
            "features": "signal bar and prior bars only",
            "training_label_boundary": "training outcomes cannot extend into test segment",
            "overlapping_candidates": True,
            "portfolio_simulation": False,
            "strategy_selected": False,
        },
        "costs_bps": {
            "spread": spread_bps,
            "slippage": slippage_bps,
            "fee_per_side": fee_bps,
        },
        "horizon_bars": horizon,
        "lookback_bars": lookback,
    }
    return records, summary


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Discover and label two-sided order-flow candidates.")
    parser.add_argument("--input", required=True, help="Footprint-bar JSONL generated by replay_engine")
    parser.add_argument("--output", required=True, help="Candidate feature/outcome JSONL")
    parser.add_argument("--rr", type=float, default=3.0)
    parser.add_argument("--horizon", type=int, default=20)
    parser.add_argument("--lookback", type=int, default=20)
    parser.add_argument("--train-fraction", type=float, default=0.70)
    parser.add_argument("--spread-bps", type=float, default=2.0)
    parser.add_argument("--slippage-bps", type=float, default=1.0)
    parser.add_argument("--fee-bps", type=float, default=0.0)
    parser.add_argument("--summary", help="Optional JSON summary path")
    return parser.parse_args()


def main() -> None:
    args = _parse_args()
    bars = load_bars(args.input)
    records, summary = discover_candidates(
        bars, rr=args.rr, horizon=args.horizon, lookback=args.lookback,
        train_fraction=args.train_fraction, spread_bps=args.spread_bps,
        slippage_bps=args.slippage_bps, fee_bps=args.fee_bps,
    )
    output = Path(args.output)
    output.parent.mkdir(parents=True, exist_ok=True)
    with output.open("w", encoding="utf-8") as handle:
        for record in records:
            handle.write(json.dumps(record, separators=(",", ":"), allow_nan=False) + "\n")
    rendered = json.dumps(summary, indent=2, allow_nan=False)
    if args.summary:
        summary_path = Path(args.summary)
        summary_path.parent.mkdir(parents=True, exist_ok=True)
        summary_path.write_text(rendered + "\n", encoding="utf-8")
    print(rendered)


if __name__ == "__main__":
    main()
