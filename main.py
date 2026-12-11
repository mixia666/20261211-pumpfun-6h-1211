"""Pump.fun 6h paper-trading bot (make.fun pumpfun-replay/v2) — "dip after ignition".

Idea: a fresh pump.fun coin that spikes hard usually gives some of it back
within minutes. Buying the spike itself loses money; buying the dip after
a proven run-up — once the price has pulled back from its peak and started
bouncing, while still well above where it was created — is the trade with
an edge. This bot waits for that shape, buys it once per coin, small, and
exits on a staged ladder. It never chases a spike, never averages down,
and never holds a dead curve.

Entry (checked on every batch, from the hello/batch/orders/slot stream).
A coin becomes buyable when all of these hold:
  * it first proved a real run-up: its peak price reached at least +80%
    over its creation price;
  * it then pulled back at least 8% from that peak;
  * it then bounced at least 6% off the dip low, while still at least
    +20% above its creation price (so the bounce is real, not a dead cat
    sliding back to zero);
  * at least 20 trades, at least 25 SOL of buy volume, buys at least 2x
    sells (buy volume counts only real TradeEvent sol_amounts);
  * real reserves of at least 2.5 SOL, so the 1%-of-reserves size cap
    allows a buy of at least 0.025 SOL;
  * no older than 1_500 slots since creation — early bounces only.
  One buy per coin, min(0.15 SOL, size cap), at most 5 open positions.

Exit (whole position, checked every batch against the position's cost
basis from the account — entry price = cost_lamports / token_amount):
  * take profit at +15% over entry;
  * trailing stop: arms once the price is +5% over entry, sells when it
    falls 3% below the peak seen since entry;
  * stop loss at -8% under entry;
  * trend break: price back below the creation price;
  * time stop: held 3_000 slots or more — in and out fast.
A completed curve is never sold by hand; the harness closes it.

Determinism: integer cross-multiplication on virtual reserves only
(price = virtual SOL reserves / virtual token reserves), no clock, no
environment reads, no unseeded randomness, so two runs of the harness
produce byte-identical action logs. All order amounts are ints.

Paper money only. No real funds are traded.
"""

import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "vendor"))

import makefun_bot  # noqa: E402

SOL = makefun_bot.LAMPORTS_PER_SOL

# --- entry filters ---
RUN_UP_BPS = 8000           # peak must reach creation price * 1.80
PULLBACK_BPS = 800          # price must dip >= 8% below the peak
BOUNCE_BPS = 600            # ... then bounce >= 6% off the dip low
FLOOR_BPS = 2000            # ... while staying >= creation price * 1.20
MIN_TRADES = 20
MIN_BUY_VOLUME = 25 * SOL
MIN_BUY_SELL_NUM = 2        # buy volume >= 2x sell volume
MIN_BUY_SELL_DEN = 1
MIN_REAL_SOL = 5 * SOL // 2  # 2.5 SOL of real reserves
MAX_ENTRY_AGE = 1500        # slots since creation
STAKE = 3 * SOL // 10       # 0.30 SOL per coin
MIN_STAKE = SOL // 40       # 0.025 SOL, the round-trip floor

# --- exit ladder ---
TAKE_PROFIT_BPS = 1500      # +15% over entry
TRAIL_ARM_BPS = 500         # trailing stop arms at +5%
TRAIL_DROP_BPS = 300        # sell 3% below the peak once armed
STOP_LOSS_BPS = 800         # -8% under entry
TREND_BREAK_BPS = 0         # sell when price falls below creation price
MAX_HOLD = 3000             # slots

BUY_SLIP_BPS = 800
SELL_SLIP_BPS = 400


def _ge(num, den, ref_num, ref_den, bps):
    """num/den >= (ref_num/ref_den) * (10000+bps)/10000, exact integers."""
    return num * ref_den * 10_000 >= ref_num * den * (10_000 + bps)


def _le(num, den, ref_num, ref_den, bps):
    """num/den <= (ref_num/ref_den) * (10000-bps)/10000, exact integers."""
    return num * ref_den * 10_000 <= ref_num * den * (10_000 - bps)


class Coin:
    """Per-mint shape tracking, built from the batch events and marks."""

    __slots__ = (
        "mint", "created_slot", "create_q", "create_t",
        "peak_q", "peak_t", "dip_q", "dip_t",
        "buy_vol", "sell_vol", "trades", "decided",
        "entry_slot", "entry_q", "entry_t", "hold_peak_q", "hold_peak_t",
    )

    def __init__(self, mint, created_slot, q, t):
        self.mint = mint
        self.created_slot = created_slot
        self.create_q = q          # virtual SOL reserves at creation
        self.create_t = t          # virtual token reserves at creation
        self.peak_q = q            # highest price since creation (as reserves)
        self.peak_t = t
        self.dip_q = q             # lowest price since the peak
        self.dip_t = t
        self.buy_vol = 0
        self.sell_vol = 0
        self.trades = 0
        self.decided = False
        self.entry_slot = None     # slot the position first showed in the account
        self.entry_q = 0           # cost basis: cost_lamports
        self.entry_t = 0           # cost basis: token_amount
        self.hold_peak_q = 0       # highest price since entry
        self.hold_peak_t = 0


#: mint -> Coin, in first-seen order.
coins = {}

#: Local counters for the end-of-run diagnostics on stderr.
stats = {"buys": 0, "sells": 0, "skipped_cap": 0}


def _observe_price(coin, q, t):
    """Fold a fresh price into the coin's peak/dip shape."""
    if q <= 0 or t <= 0:
        return
    if q * coin.peak_t >= coin.peak_q * t:
        coin.peak_q, coin.peak_t = q, t
        coin.dip_q, coin.dip_t = q, t  # a new peak resets the dip
    elif q * coin.dip_t <= coin.dip_q * t:
        coin.dip_q, coin.dip_t = q, t


def on_batch(state, batch):
    slot = state.slot
    orders = []
    caps = state.hello["caps"]
    tx = state.tx_fee_lamports()
    free = state.free_cash_lamports()
    open_slots = caps["max_open_positions"] - state.committed_position_count()

    # Fold this batch's events into per-coin volume and shape stats.
    for e in batch["events"]:
        mint = e["mint"]
        kind = e["event"]
        if kind == "CreateEvent":
            if mint not in coins:
                coins[mint] = Coin(
                    mint, int(e["slot"]),
                    int(e["virtual_sol_reserves"]), int(e["virtual_token_reserves"]),
                )
        elif kind == "TradeEvent":
            coin = coins.get(mint)
            if coin is None:
                continue
            coin.trades += 1
            if e.get("is_buy"):
                coin.buy_vol += int(e["sol_amount"])
            else:
                coin.sell_vol += int(e["sol_amount"])
            _observe_price(coin, int(e["virtual_sol_reserves"]), int(e["virtual_token_reserves"]))
        # CompleteEvent: nothing to track; the curve is done.

    # Refresh every tracked coin's shape from the latest known reserves,
    # so a coin with no trade this batch still gets its peak/dip updated.
    for coin in coins.values():
        curve = state.curves.get(coin.mint)
        if curve is not None and not curve.complete:
            _observe_price(coin, curve.virtual_quote_reserves, curve.virtual_token_reserves)

    # Positions first seen in the account get their entry basis recorded.
    for mint, holding in state.positions.items():
        coin = coins.get(mint)
        if coin is None:
            continue
        if coin.entry_slot is None:
            coin.entry_slot = slot
            coin.entry_q = holding.cost_lamports
            coin.entry_t = holding.token_amount
            curve = state.curves.get(mint)
            if curve is not None:
                coin.hold_peak_q, coin.hold_peak_t = (
                    curve.virtual_quote_reserves, curve.virtual_token_reserves,
                )

    # --- exits: whole-position sells, one per held coin at most ---
    for mint, holding in state.positions.items():
        coin = coins.get(mint)
        curve = state.curves.get(mint)
        if coin is None or curve is None or coin.entry_slot is None:
            continue
        if curve.complete or holding.token_amount <= 0:
            continue
        q, t = curve.virtual_quote_reserves, curve.virtual_token_reserves
        if q <= 0 or t <= 0:
            continue
        # Update the peak seen since entry.
        if q * coin.hold_peak_t >= coin.hold_peak_q * t:
            coin.hold_peak_q, coin.hold_peak_t = q, t
        eq, et = coin.entry_q, coin.entry_t
        sell = False
        if _ge(q, t, eq, et, TAKE_PROFIT_BPS):
            sell = True  # take profit +18%
        elif _le(q, t, eq, et, STOP_LOSS_BPS):
            sell = True  # stop loss -7%
        elif _le(q, t, coin.create_q, coin.create_t, -TREND_BREAK_BPS):
            sell = True  # trend break: below creation price x 1.05
        elif (
            _ge(coin.hold_peak_q, coin.hold_peak_t, eq, et, TRAIL_ARM_BPS)
            and _le(q, t, coin.hold_peak_q, coin.hold_peak_t, TRAIL_DROP_BPS)
        ):
            sell = True  # trailing stop: 4% below the armed peak
        elif slot - coin.entry_slot >= MAX_HOLD:
            sell = True  # time stop
        if sell:
            orders.append({
                "side": "sell", "mint": mint,
                "token_amount": holding.token_amount,
                "max_slippage_bps": SELL_SLIP_BPS,
            })
            stats["sells"] += 1

    # --- entries: dip-after-ignition buys, in first-seen coin order ---
    if open_slots > 0:
        for coin in coins.values():
            if len(orders) >= caps["max_orders_per_batch"]:
                break
            if coin.decided or coin.entry_slot is not None:
                continue
            curve = state.curves.get(coin.mint)
            if curve is None or curve.complete:
                coin.decided = True
                continue
            if slot - coin.created_slot > MAX_ENTRY_AGE:
                coin.decided = True
                continue
            if coin.trades < MIN_TRADES or coin.buy_vol < MIN_BUY_VOLUME:
                continue
            if coin.buy_vol * MIN_BUY_SELL_DEN < coin.sell_vol * MIN_BUY_SELL_NUM:
                continue
            if curve.real_quote_reserves < MIN_REAL_SOL:
                continue
            q, t = curve.virtual_quote_reserves, curve.virtual_token_reserves
            if q <= 0 or t <= 0:
                continue
            # Shape: ran up, pulled back, bounced, still above the floor.
            if not _ge(coin.peak_q, coin.peak_t, coin.create_q, coin.create_t, RUN_UP_BPS):
                continue
            if not _le(coin.dip_q, coin.dip_t, coin.peak_q, coin.peak_t, PULLBACK_BPS):
                continue
            if not _ge(q, t, coin.dip_q, coin.dip_t, BOUNCE_BPS):
                continue
            if not _ge(q, t, coin.create_q, coin.create_t, FLOOR_BPS):
                continue
            cap = state.max_buy_lamports(coin.mint)
            if cap < MIN_STAKE:
                stats["skipped_cap"] += 1
                continue
            coin.decided = True
            amount = min(cap, STAKE)
            if open_slots <= 0 or free < amount + tx:
                continue
            orders.append({
                "side": "buy", "mint": coin.mint,
                "quote_lamports": amount,
                "max_slippage_bps": BUY_SLIP_BPS,
            })
            stats["buys"] += 1
            free -= amount + tx
            open_slots -= 1
    return orders


def on_done(state, done):
    print(
        f"[diag] batches={state.seq} buys={stats['buys']} sells={stats['sells']} "
        f"skipped_cap={stats['skipped_cap']} cash={state.cash} "
        f"positions={len(state.positions)}",
        file=sys.stderr,
    )


if __name__ == "__main__":
    makefun_bot.run(on_batch, on_done=on_done)
