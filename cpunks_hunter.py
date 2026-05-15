#!/usr/bin/env python3
"""
CPUNKS Hunter + Auto-Mint Bot (v2 - GACOR Edition)
Bruteforce timestamp → get mintCode → auto sign & send tx

Fixes & Improvements over v1:
  - Worker pool (no memory bomb from 100k+ tasks)
  - Proper rate-limit handling with retry queue
  - EIP-1559 transaction support (maxFeePerGas + maxPriorityFeePerGas)
  - Resume capability (saves progress to disk)
  - Multi-hit mode (keep hunting after first mint)
  - Graceful shutdown with Ctrl+C
  - Proxy support for IP rotation
  - Exponential backoff on network errors
  - Proper stats with ETA

Usage:
  python3 cpunks_hunter.py --wallet 0xYOUR_WALLET
  python3 cpunks_hunter.py --wallet 0xYOUR_WALLET --key 0xPRIVATE_KEY
  python3 cpunks_hunter.py --wallet 0xYOUR_WALLET --key 0xPRIVATE_KEY --multi
  python3 cpunks_hunter.py --wallet 0xYOUR_WALLET --proxy http://user:pass@host:port

WARNING: Never share your private key. Run on trusted machine only.
"""

import asyncio
import aiohttp
import argparse
import random
import json
import time
import signal
import sys
import os
from datetime import datetime, timezone
from collections import deque
from pathlib import Path

from web3 import Web3
from eth_account import Account

# ── Config ───────────────────────────────────────────────────────────────────

API           = "https://unixpunks.xyz/api"
RPC           = "https://ethereum-rpc.publicnode.com"
RPC_FALLBACKS = [
    "https://rpc.ankr.com/eth",
    "https://eth.llamarpc.com",
    "https://1rpc.io/eth",
]
CONTRACT_ADDR = "0x9E464d954E07abeD84081F399feE729FF99f8f93"
CHAIN_ID      = 1

# Retry config
MAX_RETRIES       = 3
BACKOFF_BASE      = 1.5   # exponential backoff base seconds
RATE_LIMIT_BUFFER = 0.5   # extra seconds after rate limit wait

# Progress file
PROGRESS_FILE = "cpunks_progress.json"

ABI = [
    {
        "inputs": [
            {"internalType": "bytes32", "name": "mintCode",  "type": "bytes32"},
            {"internalType": "bytes",   "name": "signature", "type": "bytes"}
        ],
        "name": "mint",
        "outputs": [],
        "stateMutability": "payable",
        "type": "function"
    },
    {
        "inputs": [],
        "name": "MINT_PRICE",
        "outputs": [{"internalType": "uint256", "name": "", "type": "uint256"}],
        "stateMutability": "view",
        "type": "function"
    },
    {
        "inputs": [],
        "name": "totalMinted",
        "outputs": [{"internalType": "uint256", "name": "", "type": "uint256"}],
        "stateMutability": "view",
        "type": "function"
    }
]

HEADERS = {
    "Content-Type": "application/json",
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                  "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
    "Origin": "https://unixpunks.xyz",
    "Referer": "https://unixpunks.xyz/",
    "Accept": "application/json",
    "Accept-Language": "en-US,en;q=0.9",
}

# ── Globals for graceful shutdown ─────────────────────────────────────────────

_shutdown = False

def _handle_signal(sig, frame):
    global _shutdown
    _shutdown = True
    print("\n\n⚠️  Shutdown requested — finishing current requests...")

signal.signal(signal.SIGINT, _handle_signal)
signal.signal(signal.SIGTERM, _handle_signal)

# ── Progress save/load ────────────────────────────────────────────────────────

def save_progress(batch: int, tried: set, hits: list):
    data = {
        "batch": batch,
        "tried": sorted(tried),
        "hits": hits,
        "saved_at": int(time.time()),
    }
    tmp = PROGRESS_FILE + ".tmp"
    with open(tmp, "w") as f:
        json.dump(data, f)
    os.replace(tmp, PROGRESS_FILE)

def load_progress(batch: int) -> tuple:
    """Load progress for the same batch. Returns (tried_set, hits_list)."""
    try:
        with open(PROGRESS_FILE, "r") as f:
            data = json.load(f)
        if data.get("batch") == batch:
            print(f"📂 Resuming: {len(data['tried']):,} timestamps already tried")
            return set(data["tried"]), data.get("hits", [])
    except (FileNotFoundError, json.JSONDecodeError, KeyError):
        pass
    return set(), []

# ── API helpers with retry ────────────────────────────────────────────────────

async def _request_with_retry(session, method, url, retries=MAX_RETRIES, **kwargs):
    """Make HTTP request with exponential backoff retry."""
    for attempt in range(retries):
        try:
            if method == "GET":
                async with session.get(url, **kwargs) as r:
                    if r.status == 200:
                        return await r.json()
                    elif r.status == 429:
                        return {"error": "rate_limit", "retryInMs": 3000}
                    else:
                        body = await r.text()
                        return {"error": f"http_{r.status}", "body": body}
            else:
                async with session.post(url, **kwargs) as r:
                    if r.status == 200:
                        return await r.json()
                    elif r.status == 429:
                        return {"error": "rate_limit", "retryInMs": 3000}
                    else:
                        body = await r.text()
                        try:
                            return json.loads(body)
                        except Exception:
                            return {"error": f"http_{r.status}", "body": body}
        except (aiohttp.ClientError, asyncio.TimeoutError) as e:
            if attempt < retries - 1:
                wait = BACKOFF_BASE ** (attempt + 1) + random.uniform(0, 1)
                await asyncio.sleep(wait)
            else:
                return {"error": f"request_error:{e}"}
    return {"error": "max_retries_exceeded"}


async def get_schedule(session):
    return await _request_with_retry(
        session, "GET", f"{API}/schedule",
        headers=HEADERS,
        timeout=aiohttp.ClientTimeout(total=15),
    )


async def find_mint_code(session, timestamp: int, wallet: str):
    return await _request_with_retry(
        session, "POST", f"{API}/find-mint-code",
        headers=HEADERS,
        json={"timestamp": timestamp, "wallet": wallet},
        timeout=aiohttp.ClientTimeout(total=12),
    )


async def get_signature(session, mint_code: str, wallet: str):
    return await _request_with_retry(
        session, "POST", f"{API}/sign-mint-code",
        headers=HEADERS,
        json={"mintCode": mint_code, "wallet": wallet},
        timeout=aiohttp.ClientTimeout(total=15),
        retries=5,  # more retries for signature - this is critical
    )

# ── On-chain mint (EIP-1559) ──────────────────────────────────────────────────

def get_web3():
    """Get connected Web3 instance with fallback RPCs."""
    for rpc in [RPC] + RPC_FALLBACKS:
        try:
            w3 = Web3(Web3.HTTPProvider(rpc, request_kwargs={"timeout": 15}))
            if w3.is_connected():
                return w3
        except Exception:
            continue
    raise Exception("All RPCs failed to connect")


def send_mint_tx(private_key: str, wallet: str, mint_code: str, signature: str, price_wei: int):
    w3 = get_web3()

    contract = w3.eth.contract(
        address=Web3.to_checksum_address(CONTRACT_ADDR), abi=ABI
    )

    mint_code_bytes = bytes.fromhex(mint_code.removeprefix("0x"))
    sig_bytes       = bytes.fromhex(signature.removeprefix("0x"))
    wallet_cs       = Web3.to_checksum_address(wallet)

    nonce = w3.eth.get_transaction_count(wallet_cs, "pending")

    # EIP-1559 gas pricing
    latest_block = w3.eth.get_block("latest")
    base_fee     = latest_block.get("baseFeePerGas", w3.eth.gas_price)
    # Priority fee: use eth_maxPriorityFeePerGas if available, else 2 gwei
    try:
        max_priority = w3.eth.max_priority_fee
    except Exception:
        max_priority = Web3.to_wei(2, "gwei")

    # Max fee = 2x base fee + priority (ensures inclusion even if base fee spikes)
    max_fee = int(base_fee * 2) + max_priority

    # Gas estimation
    try:
        gas_est = contract.functions.mint(mint_code_bytes, sig_bytes).estimate_gas(
            {"from": wallet_cs, "value": price_wei}
        )
        gas_limit = int(gas_est * 1.25)
    except Exception as e:
        print(f"⚠️  Gas estimate failed ({e}) — using 180000")
        gas_limit = 180000

    tx = contract.functions.mint(mint_code_bytes, sig_bytes).build_transaction({
        "chainId":              CHAIN_ID,
        "from":                 wallet_cs,
        "value":                price_wei,
        "gas":                  gas_limit,
        "maxFeePerGas":         max_fee,
        "maxPriorityFeePerGas": max_priority,
        "nonce":                nonce,
        "type":                 2,  # EIP-1559
    })

    signed  = Account.sign_transaction(tx, private_key)
    tx_hash = w3.eth.send_raw_transaction(signed.raw_transaction)
    return tx_hash.hex()

# ── Auto-mint flow ────────────────────────────────────────────────────────────

async def auto_mint(session, mint_code: str, wallet: str, private_key):
    print(f"\n🔏 Fetching backend signature...")
    sig_data = await get_signature(session, mint_code, wallet)

    if not sig_data.get("ok"):
        err = sig_data.get("error", "unknown")
        print(f"❌ Signature failed: {err}")
        print(f"   → Paste mintCode manually on https://unixpunks.xyz")
        print(f"   → mintCode: {mint_code}")
        return False

    signature = sig_data["signature"]
    price_wei = int(sig_data["priceWei"])
    print(f"✅ Signature OK — Price: {price_wei / 1e18:.6f} ETH")

    if not private_key:
        print("\n📋 No private key — mint manually:")
        print(f"   1. Go to https://unixpunks.xyz")
        print(f"   2. Connect wallet : {wallet}")
        print(f"   3. Paste mintCode : {mint_code}")
        print(f"   4. Click 'mint this punk →'")
        return True

    print(f"📤 Sending mint transaction (EIP-1559)...")
    try:
        tx_hash = send_mint_tx(private_key, wallet, mint_code, signature, price_wei)
        print(f"\n🎉 TX SENT!")
        print(f"   Hash  : 0x{tx_hash}" if not tx_hash.startswith("0x") else f"   Hash  : {tx_hash}")
        print(f"   Track : https://etherscan.io/tx/0x{tx_hash}" if not tx_hash.startswith("0x") else f"   Track : https://etherscan.io/tx/{tx_hash}")

        # Save TX record
        tx_record = {
            "tx_hash":   tx_hash,
            "mint_code": mint_code,
            "wallet":    wallet,
            "price_wei": price_wei,
            "price_eth": price_wei / 1e18,
            "sent_at":   int(time.time()),
            "sent_at_human": datetime.now(timezone.utc).isoformat(),
        }
        with open("cpunks_mint_tx.json", "w") as f:
            json.dump(tx_record, f, indent=2)
        print("💾 Saved to cpunks_mint_tx.json")

        # Append to history
        history_file = "cpunks_mint_history.jsonl"
        with open(history_file, "a") as f:
            f.write(json.dumps(tx_record) + "\n")

        return True

    except Exception as e:
        print(f"❌ TX failed: {e}")
        print(f"   mintCode  : {mint_code}")
        print(f"   Signature : {signature}")
        print("   → Try minting manually on the site.")
        return False

# ── Worker-based hunter ───────────────────────────────────────────────────────

async def hunt(wallet: str, private_key, concurrency: int, mode: str, multi_hit: bool, proxy: str = None):
    global _shutdown

    print(f"\n🎯 CPUNKS Hunter + Auto-Mint (v2 GACOR)")
    print(f"   Wallet      : {wallet}")
    print(f"   Auto-mint   : {'✅ YES (EIP-1559)' if private_key else '❌ NO (manual paste)'}")
    print(f"   Concurrency : {concurrency} | Mode: {mode}")
    print(f"   Multi-hit   : {'✅ Keep hunting' if multi_hit else '⛔ Stop after first'}")
    print(f"   Proxy       : {proxy or 'None'}")
    print("─" * 60)

    # Session with optional proxy
    connector = aiohttp.TCPConnector(limit=concurrency + 5, ttl_dns_cache=60)
    session_kwargs = {"connector": connector}
    if proxy:
        session_kwargs["trust_env"] = True

    async with aiohttp.ClientSession(**session_kwargs) as session:
        print("📡 Fetching schedule...")

        # Wait for active batch
        while not _shutdown:
            schedule = await get_schedule(session)
            if "error" in schedule and "request_error" in schedule.get("error", ""):
                print(f"❌ Schedule fetch failed: {schedule['error']}")
                print("   Retrying in 10s...")
                await asyncio.sleep(10)
                continue

            active_batch = schedule.get("activeBatch")
            if active_batch:
                break

            now = datetime.now(timezone.utc)
            upcoming = []
            for w in schedule.get("windows", []):
                start_iso = w.get("startIso")
                if not start_iso:
                    continue
                try:
                    start_dt = datetime.fromisoformat(start_iso.replace("Z", "+00:00"))
                except Exception:
                    continue
                if start_dt > now:
                    upcoming.append((start_dt, w))

            if not upcoming:
                print("⚠️  No active/upcoming batch. Rechecking in 60s...")
                await asyncio.sleep(60)
                continue

            start_dt, nxt = sorted(upcoming, key=lambda x: x[0])[0]
            wait_s = max(1, int((start_dt - now).total_seconds()) + 1)
            print(f"⏳ No active batch. Next: Batch {nxt['batch']} at {nxt['startIso']}")
            print(f"   Range: {nxt['tsRangeStart']} → {nxt['tsRangeEnd']} | waiting {wait_s}s...")

            # Sleep in chunks so we can respond to shutdown
            for _ in range(wait_s):
                if _shutdown:
                    print("🛑 Shutdown during wait.")
                    return
                await asyncio.sleep(1)

        if _shutdown:
            return

        window = next(
            (w for w in schedule.get("windows", []) if w["batch"] == active_batch), None
        )
        if not window:
            print("❌ Active batch window not found in schedule.")
            return

        ts_start  = window["tsRangeStart"]
        ts_end    = window["tsRangeEnd"]
        total_win = window.get("timestampsCount", 1111)
        consumed  = window.get("consumedCount", 0)
        remaining = total_win - consumed
        total_ts  = ts_end - ts_start + 1
        hit_rate  = (remaining / total_ts * 100) if total_ts > 0 else 0

        print(f"✅ Batch {active_batch} LIVE")
        print(f"   Range      : {ts_start} → {ts_end} ({total_ts:,} timestamps)")
        print(f"   Remaining  : {remaining}/{total_win} winners")
        print(f"   Hit chance : ~{hit_rate:.2f}% per timestamp")
        print("─" * 60)

        # Load progress for resume
        tried, hits = load_progress(active_batch)

        # Build timestamp list excluding already-tried
        all_ts = [ts for ts in range(ts_start, ts_end + 1) if ts not in tried]
        total_to_try = len(all_ts) + len(tried)

        if not all_ts:
            print("✅ All timestamps already tried for this batch!")
            return

        # Shuffle based on mode
        if mode == "random":
            random.shuffle(all_ts)
        elif mode == "spread":
            # Evenly spread first pass, then fill gaps randomly
            step = max(1, len(all_ts) // 500)
            spread_list = all_ts[::step]
            rest = all_ts[1::1]  # rest after spread
            rest_set = set(spread_list)
            rest = [t for t in all_ts if t not in rest_set]
            random.shuffle(rest)
            all_ts = spread_list + rest
        # sequential: keep as-is

        print(f"🔫 Hunting... ({len(all_ts):,} timestamps to try)\n")

        # Use asyncio.Queue for worker pool pattern
        queue = asyncio.Queue()
        for ts in all_ts:
            queue.put_nowait(ts)

        # Retry queue for rate-limited timestamps
        retry_queue = asyncio.Queue()

        # Shared state
        stats = {
            "tried": len(tried),
            "hits": len(hits),
            "errors": 0,
            "rate_limits": 0,
            "start_time": time.time(),
        }
        rate_limit_lock = asyncio.Lock()
        rate_limit_until = 0.0

        async def worker(worker_id: int):
            nonlocal rate_limit_until

            while not _shutdown:
                # Check retry queue first
                try:
                    ts = retry_queue.get_nowait()
                except asyncio.QueueEmpty:
                    try:
                        ts = queue.get_nowait()
                    except asyncio.QueueEmpty:
                        break

                if ts in tried:
                    continue

                # Respect rate limit globally
                async with rate_limit_lock:
                    now = time.time()
                    if now < rate_limit_until:
                        wait = rate_limit_until - now + RATE_LIMIT_BUFFER
                        # Release lock before sleeping
                if now < rate_limit_until:
                    await asyncio.sleep(rate_limit_until - time.time() + RATE_LIMIT_BUFFER)

                if _shutdown:
                    break

                # Make request (with proxy if set)
                req_kwargs = {}
                if proxy:
                    req_kwargs["proxy"] = proxy

                data = await find_mint_code(session, ts, wallet)
                tried.add(ts)
                stats["tried"] += 1
                err = data.get("error", "")

                # ── HIT! ──
                if data.get("ok") and data.get("mintCode"):
                    mint_code = data["mintCode"]
                    dt = datetime.fromtimestamp(ts, tz=timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC')

                    print(f"\n{'=' * 60}")
                    print(f"🎉 HIT!  Timestamp : {ts}")
                    print(f"         Human time: {dt}")
                    print(f"         mintCode  : {mint_code}")
                    print(f"{'=' * 60}")

                    hit_record = {
                        "timestamp":  ts,
                        "human_time": dt,
                        "mintCode":   mint_code,
                        "wallet":     wallet,
                        "batch":      active_batch,
                        "found_at":   int(time.time()),
                    }
                    hits.append(hit_record)
                    stats["hits"] += 1

                    # Save hit
                    with open("cpunks_hit.json", "w") as f:
                        json.dump(hit_record, f, indent=2)
                    # Append to hits history
                    with open("cpunks_hits_history.jsonl", "a") as f:
                        f.write(json.dumps(hit_record) + "\n")
                    print("💾 Saved to cpunks_hit.json")

                    # Auto-mint
                    await auto_mint(session, mint_code, wallet, private_key)

                    if not multi_hit:
                        # Signal all workers to stop
                        while not queue.empty():
                            try:
                                queue.get_nowait()
                            except asyncio.QueueEmpty:
                                break
                        return

                # ── Rate limits ──
                elif err == "rate_limit":
                    wait_s = data.get("retryInMs", 3000) / 1000
                    async with rate_limit_lock:
                        rate_limit_until = time.time() + wait_s
                    stats["rate_limits"] += 1
                    tried.discard(ts)  # retry this timestamp
                    stats["tried"] -= 1
                    retry_queue.put_nowait(ts)
                    await asyncio.sleep(wait_s + RATE_LIMIT_BUFFER)

                elif err == "rate_limit_wallet":
                    wait_s = data.get("retryInMs", 5000) / 1000
                    async with rate_limit_lock:
                        rate_limit_until = time.time() + wait_s
                    stats["rate_limits"] += 1
                    tried.discard(ts)
                    stats["tried"] -= 1
                    retry_queue.put_nowait(ts)
                    print(f"⏳ Wallet rate limited — pausing {wait_s:.1f}s")
                    await asyncio.sleep(wait_s + RATE_LIMIT_BUFFER)

                elif err == "no_active_batch":
                    print("⚠️  Batch closed! Stopping hunt.")
                    while not queue.empty():
                        try:
                            queue.get_nowait()
                        except asyncio.QueueEmpty:
                            break
                    return

                elif err and "request_error" in err:
                    stats["errors"] += 1
                    # Retry with backoff
                    tried.discard(ts)
                    stats["tried"] -= 1
                    retry_queue.put_nowait(ts)
                    await asyncio.sleep(random.uniform(1, 3))

                # invalid_timestamp / already_used / already_issued → silent miss

        # Stats printer
        async def print_stats():
            while not _shutdown:
                await asyncio.sleep(10)
                if _shutdown:
                    break
                elapsed = time.time() - stats["start_time"]
                rate = stats["tried"] / elapsed if elapsed > 0 else 0
                pct = stats["tried"] / total_to_try * 100 if total_to_try > 0 else 0
                remaining_ts = total_to_try - stats["tried"]
                eta_s = remaining_ts / rate if rate > 0 else 0
                eta_m = eta_s / 60

                print(
                    f"   📊 {stats['tried']:,}/{total_to_try:,} "
                    f"({pct:.1f}%) | "
                    f"{rate:.1f} req/s | "
                    f"Hits: {stats['hits']} | "
                    f"Errors: {stats['errors']} | "
                    f"RL: {stats['rate_limits']} | "
                    f"ETA: {eta_m:.0f}m"
                )

                # Save progress every 10s
                save_progress(active_batch, tried, hits)

        # Progress saver on shutdown
        async def progress_saver():
            while not _shutdown:
                await asyncio.sleep(30)
            save_progress(active_batch, tried, hits)

        # Launch workers + stats
        stats_task    = asyncio.create_task(print_stats())
        saver_task    = asyncio.create_task(progress_saver())
        workers       = [asyncio.create_task(worker(i)) for i in range(concurrency)]

        await asyncio.gather(*workers, return_exceptions=True)

        _shutdown = True
        stats_task.cancel()
        saver_task.cancel()

        # Final save
        save_progress(active_batch, tried, hits)

        elapsed = time.time() - stats["start_time"]
        print(f"\n{'─' * 60}")
        print(f"✅ Hunt complete!")
        print(f"   Tried     : {stats['tried']:,}/{total_to_try:,} timestamps")
        print(f"   Hits      : {stats['hits']}")
        print(f"   Errors    : {stats['errors']}")
        print(f"   Rate lims : {stats['rate_limits']}")
        print(f"   Duration  : {elapsed/60:.1f} minutes")
        print(f"   Avg speed : {stats['tried']/elapsed:.1f} req/s" if elapsed > 0 else "")

# ── CLI ───────────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="CPUNKS Hunter + Auto-Mint (v2 GACOR)",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  # Hunt only (manual mint)
  python3 cpunks_hunter.py --wallet 0xABC...

  # Hunt + auto-mint
  python3 cpunks_hunter.py --wallet 0xABC... --key 0xPRIVATE_KEY

  # Multi-hit (keep hunting after mint)
  python3 cpunks_hunter.py --wallet 0xABC... --key 0xKEY --multi

  # With proxy
  python3 cpunks_hunter.py --wallet 0xABC... --proxy http://user:pass@host:port

  # Higher concurrency (careful with rate limits)
  python3 cpunks_hunter.py --wallet 0xABC... --concurrency 3 --mode spread
        """
    )
    parser.add_argument("--wallet",      required=True, help="Ethereum wallet (0x...)")
    parser.add_argument("--key",         default=None,  help="Private key for auto-mint (optional)")
    parser.add_argument("--concurrency", type=int, default=2, help="Parallel workers (default: 2)")
    parser.add_argument("--mode",        choices=["random", "sequential", "spread"], default="random",
                        help="Timestamp traversal order (default: random)")
    parser.add_argument("--multi",       action="store_true", help="Keep hunting after first hit")
    parser.add_argument("--proxy",       default=None, help="HTTP/SOCKS proxy URL")
    parser.add_argument("--reset",       action="store_true", help="Reset progress and start fresh")
    args = parser.parse_args()

    # Validate wallet
    if not args.wallet.startswith("0x") or len(args.wallet) != 42:
        print("❌ Invalid wallet address. Must be 0x + 40 hex chars.")
        sys.exit(1)

    # Validate private key if provided
    pk = args.key
    if pk:
        if not pk.startswith("0x"):
            pk = "0x" + pk
        if len(pk) != 66:
            print("❌ Invalid private key length. Must be 64 hex chars (with or without 0x prefix).")
            sys.exit(1)
        # Verify key matches wallet
        try:
            derived = Account.from_key(pk).address.lower()
            if derived != args.wallet.lower():
                print(f"⚠️  WARNING: Private key derives to {derived}")
                print(f"   but wallet specified is {args.wallet.lower()}")
                print(f"   Using derived address: {derived}")
                args.wallet = derived
        except Exception as e:
            print(f"❌ Invalid private key: {e}")
            sys.exit(1)

    # Reset progress if requested
    if args.reset and os.path.exists(PROGRESS_FILE):
        os.remove(PROGRESS_FILE)
        print("🗑️  Progress reset.")

    asyncio.run(hunt(args.wallet, pk, args.concurrency, args.mode, args.multi, args.proxy))
