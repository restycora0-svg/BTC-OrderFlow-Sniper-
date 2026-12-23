import json

from app.research.discovery import discover_candidates, load_bars


def _bar(start, o, h, low, close, delta=0.0, volume=10.0):
    return {
        "start_ms": start, "end_ms": start + 60_000,
        "open": o, "high": h, "low": low, "close": close,
        "buy_volume": (volume + delta) / 2,
        "sell_volume": (volume - delta) / 2,
        "delta": delta, "total_volume": volume, "trade_count": 5,
    }


def test_candidate_dataset_is_two_sided_and_uses_next_open_entry():
    bars = [_bar(i * 60_000, 100, 102, 99, 101, 2) for i in range(40)]
    # The next candle reaches the long target but not the short stop.
    bars[21] = _bar(21 * 60_000, 101, 108, 100, 107, 4)
    records, summary = discover_candidates(
        bars, rr=3, horizon=3, lookback=5, train_fraction=0.7,
        spread_bps=0, slippage_bps=0, fee_bps=0,
    )
    assert records
    assert {r["outcome"]["side"] for r in records} == {"long", "short"}
    assert summary["methodology"]["strategy_selected"] is False
    long_record = next(r for r in records if r["outcome"]["signal_index"] == 20 and r["outcome"]["side"] == "long")
    assert long_record["outcome"]["raw_entry"] == bars[21]["open"]
    assert long_record["outcome"]["entry_time_ms"] == bars[21]["start_ms"]


def test_ambiguous_bar_resolves_stop_first_and_costs_reduce_net_result():
    bars = [_bar(i * 60_000, 100, 102, 99, 101, 1) for i in range(12)]
    bars[6] = _bar(6 * 60_000, 100, 110, 90, 101, 0)
    no_cost, _ = discover_candidates(
        bars, rr=3, horizon=2, lookback=3, train_fraction=0.5,
        spread_bps=0, slippage_bps=0, fee_bps=0,
    )
    costed, _ = discover_candidates(
        bars, rr=3, horizon=2, lookback=3, train_fraction=0.5,
        spread_bps=4, slippage_bps=2, fee_bps=1,
    )
    no_cost_long = next(r for r in no_cost if r["outcome"]["signal_index"] == 5 and r["outcome"]["side"] == "long")
    costed_long = next(r for r in costed if r["outcome"]["signal_index"] == 5 and r["outcome"]["side"] == "long")
    assert no_cost_long["outcome"]["exit_reason"] == "stop"
    assert costed_long["outcome"]["net_r"] < no_cost_long["outcome"]["net_r"]


def test_training_labels_do_not_cross_chronological_split():
    bars = [_bar(i * 60_000, 100, 102, 99, 101) for i in range(100)]
    records, summary = discover_candidates(
        bars, rr=3, horizon=5, lookback=10, train_fraction=0.7,
    )
    split = summary["split_index"]
    assert all(r["outcome"]["signal_index"] + 5 < split for r in records if r["segment"] == "train")
    assert all(r["outcome"]["signal_index"] >= split for r in records if r["segment"] == "test")


def test_load_bars_rejects_missing_fields(tmp_path):
    path = tmp_path / "bars.jsonl"
    path.write_text(json.dumps({"start_ms": 1}) + "\n")
    try:
        load_bars(str(path))
    except ValueError as exc:
        assert "missing fields" in str(exc)
    else:
        raise AssertionError("expected malformed input to be rejected")
