#!/usr/bin/env python3
# Copyright (C) 2026 Jason Rhinelander
#
# This program is free software: you can redistribute it and/or modify
# it under the terms of the GNU General Public License as published by
# the Free Software Foundation, either version 3 of the License, or
# (at your option) any later version.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
# GNU General Public License for more details.
#
# You should have received a copy of the GNU General Public License
# along with this program.  If not, see <https://www.gnu.org/licenses/>.

"""
Chainflip validator monitoring bot.

Usage:
  ./monitor_validators.py [config_file]

Config file defaults to monitor_validators.toml in the same directory.

Telegram commands:
  /start                  - Welcome message
  /register <operator>    - Add an operator to your watch list
  /unregister             - Remove an operator from your watch list
  /status                 - Show current status of all monitored operators
  /network                - Show global network statistics
  /auction                - Show the projected next-epoch auction by operator
"""

import asyncio
import logging
import sqlite3
import sys
import time
import tomllib
from collections import Counter
from pathlib import Path
from eth_utils import is_address, to_checksum_address
from substrateinterface import SubstrateInterface
from scalecodec.utils.ss58 import ss58_encode
from telegram import BotCommand, ForceReply, InlineKeyboardButton, InlineKeyboardMarkup, Update
from telegram.ext import Application, CommandHandler, CallbackQueryHandler, MessageHandler, ContextTypes, filters
from telegram.constants import ParseMode

logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
logging.getLogger('httpx').setLevel(logging.WARNING)
log = logging.getLogger(__name__)

# ── Constants ────────────────────────────────────────────────────────────────

HEARTBEAT_BLOCK_INTERVAL = 150

# State chain block time, used to turn a remaining-blocks count into a duration.
BLOCK_SECONDS = 6

# Reputation thresholds. Max is the cap a fully-healthy validator sits at; the
# chain's floor (ReputationPointFloorAndCeiling) is its mirror image.
REP_MAX      = 2880
REP_WARNING  = 2500
REP_ALERT    = 1000
REP_CRITICAL = 0
REP_MIN      = -REP_MAX
# A small tolerance above the floor. An offline node bleeds reputation from
# many penalties at once — missed heartbeats, per-chain liveness checks, missed
# witnessing and authorship — so it drops to the floor quickly and then sits
# pinned there. Anything in this band is dead or long-offline rather than
# merely misbehaving.
REP_DEAD     = REP_MIN + 60

# Consecutive-drop requirements per level
DROPS_WARNING  = 4
DROPS_ALERT    = 2
DROPS_CRITICAL = 1

# How many subject names to spell out in the /status bulk-ack button before
# collapsing the rest into "+N more".
ACK_BUTTON_NAMES = 4

SCAN_VALIDATOR = 'https://scan.chainflip.io/validators'
SCAN_OPERATOR  = 'https://scan.chainflip.io/operators'

# Chainflip SS58 prefix; ETH-derived accounts are 12 zero bytes + 20-byte address.
CHAINFLIP_SS58_PREFIX = 2112

# Severity levels in ascending order, plus the 'recovery' marker prefixed to
# alerts that carry only good news and the 'dead' /network reputation band —
# populated from config at startup
EMOJI = {}  # ok / warning / alert / critical / recovery / dead -> str

# Optional "quiet hours" window during which persistent-critical *reminders*
# are suppressed (transition alerts still fire). Tuple of ((start_h, start_m),
# (end_h, end_m)) in the host's local time, or None to disable.
SLEEP_WINDOW = None

SEVERITY_RANK = {'ok': 0, 'warning': 1, 'alert': 2, 'critical': 3}

def worst(*severities):
    return max(severities, key=lambda s: SEVERITY_RANK[s])

def e(key):
    """Return the configured emoji for a severity level (or 'recovery')."""
    return EMOJI[key]

def relative_time(timestamp):
    """Format a unix timestamp as a relative time string."""
    diff = int(time.time() - timestamp)
    if diff < 0:
        return 'just now'
    if diff < 60:
        return f'{diff}s ago'
    if diff < 3600:
        return f'{diff // 60}m {diff % 60}s ago'
    if diff < 86400:
        return f'{diff // 3600}h {(diff % 3600) // 60}m ago'
    return f'{diff // 86400}d {(diff % 86400) // 3600}h ago'

def short_addr(addr):
    """Abbreviate a Chainflip address to a consistent short form."""
    return f'{addr[:6]}…{addr[-4:]}'

def parse_eth_addr(s):
    """Parse a 0x… ETH address string into 20 raw bytes; return None if invalid."""
    s = s.strip()
    if not is_address(s):
        return None
    return bytes.fromhex(s[2:].lower())

def eth_to_ss58(raw):
    """Convert 20 raw ETH address bytes to the on-chain Chainflip SS58 (cF…) form."""
    return ss58_encode(b'\x00' * 12 + raw, ss58_format=CHAINFLIP_SS58_PREFIX)

def wallet_display(raw):
    """EIP-55 checksummed 0x… display form for 20 raw bytes."""
    return to_checksum_address(raw)

def wallet_short(raw):
    c = wallet_display(raw)
    return f'{c[:6]}…{c[-4:]}'

def op_link(operator, vanity_map=None):
    """Return operator display with a clickable abbreviated address link."""
    name = (vanity_map or {}).get(operator)
    short = short_addr(operator)
    link = f'<a href="{SCAN_OPERATOR}/{operator}">{short}</a>'
    if name:
        return f'<b>{name}</b> ({link})'
    return link

# ── Database ─────────────────────────────────────────────────────────────────

def db_connect(path):
    conn = sqlite3.connect(path, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute('PRAGMA journal_mode=WAL')
    conn.executescript('''
        CREATE TABLE IF NOT EXISTS subscriptions (
            chat_id            INTEGER,
            operator           TEXT,
            last_severity      TEXT DEFAULT NULL,
            -- Highest epoch we've already run the auction-dropout check for.
            -- Used to fire at most one alert per epoch per (chat_id, operator).
            last_checked_epoch INTEGER,
            PRIMARY KEY (chat_id, operator)
        );

        CREATE TABLE IF NOT EXISTS validator_state (
            chat_id           INTEGER,
            operator          TEXT,
            validator         TEXT,
            reputation        INTEGER  DEFAULT 0,
            consecutive_drops INTEGER  DEFAULT 0,
            alert_offline     INTEGER  DEFAULT 0,
            alert_warning     INTEGER  DEFAULT 0,
            alert_alert       INTEGER  DEFAULT 0,
            alert_critical    INTEGER  DEFAULT 0,
            last_reminder     REAL     DEFAULT 0,
            -- Acknowledgement flags: when set (by a user tapping the ack
            -- button on an alert), future reminders for that condition are
            -- suppressed until the condition transitions.
            ack_offline       INTEGER  DEFAULT 0,
            ack_critical      INTEGER  DEFAULT 0,
            -- Snapshot of the reputation value the last time it changed, and
            -- when that change happened. Used to display the trend.
            last_change_rep   INTEGER,
            last_change_time  REAL,
            PRIMARY KEY (chat_id, operator, validator)
        );

        CREATE TABLE IF NOT EXISTS operator_state (
            chat_id            INTEGER,
            operator           TEXT,
            alert_alert_agg    INTEGER DEFAULT 0,
            alert_critical_agg INTEGER DEFAULT 0,
            last_reminder      REAL    DEFAULT 0,
            ack_critical_agg   INTEGER DEFAULT 0,
            PRIMARY KEY (chat_id, operator)
        );

        CREATE TABLE IF NOT EXISTS wallets (
            chat_id  INTEGER,
            wallet   BLOB,     -- 20 raw bytes of ETH address
            label    TEXT,
            PRIMARY KEY (chat_id, wallet)
        );
    ''')
    # Schema migration for older DBs missing the trend-tracking columns.
    existing = {row['name'] for row in conn.execute('PRAGMA table_info(validator_state)').fetchall()}
    if 'last_change_rep' not in existing:
        conn.execute('ALTER TABLE validator_state ADD COLUMN last_change_rep INTEGER')
    if 'last_change_time' not in existing:
        conn.execute('ALTER TABLE validator_state ADD COLUMN last_change_time REAL')
    if 'ack_offline' not in existing:
        conn.execute('ALTER TABLE validator_state ADD COLUMN ack_offline INTEGER DEFAULT 0')
    if 'ack_critical' not in existing:
        conn.execute('ALTER TABLE validator_state ADD COLUMN ack_critical INTEGER DEFAULT 0')
    op_existing = {row['name'] for row in conn.execute('PRAGMA table_info(operator_state)').fetchall()}
    if 'ack_critical_agg' not in op_existing:
        conn.execute('ALTER TABLE operator_state ADD COLUMN ack_critical_agg INTEGER DEFAULT 0')
    # Track the most recent epoch we've already done the epoch-dropout check for,
    # per (chat_id, operator). Set to the chain's current epoch on first install
    # so we don't alert about all-historic dropouts the first time the daemon runs.
    sub_existing = {row['name'] for row in conn.execute('PRAGMA table_info(subscriptions)').fetchall()}
    if 'last_checked_epoch' not in sub_existing:
        conn.execute('ALTER TABLE subscriptions ADD COLUMN last_checked_epoch INTEGER')
    conn.commit()
    return conn

# ── Chain queries ─────────────────────────────────────────────────────────────

def fetch_chain_data(api):
    current_block = api.get_block_number(api.get_chain_head())
    block_timestamp = api.query('Timestamp', 'Now').value / 1000  # ms -> seconds

    vanity_map = dict(api.query('AccountRoles', 'VanityNames').value or [])

    all_reputations = {
        str(k): (v.value or {}).get('reputation_points', 0)
        for k, v in api.query_map('Reputation', 'Reputations')
    }
    all_heartbeats = {
        str(k): v.value
        for k, v in api.query_map('Reputation', 'LastHeartbeat')
    }

    authorities = set(api.query('Validator', 'CurrentAuthorities').value or [])
    active_bidders = set(api.query('Validator', 'ActiveBidder').value or [])

    all_versions = {
        str(k): _version_tuple(v.value)
        for k, v in api.query_map('Validator', 'NodeCFEVersion')
    }

    # Current epoch, the auction cutoff bond, and the per-operator delegation
    # snapshots for this epoch. The snapshot for (current_epoch, op) lists the
    # validators that actually entered the epoch under that operator; the bond
    # is the auction cutoff so we can tell whether an operator could have
    # afforded more validators than they got admitted.
    current_epoch = api.query('Validator', 'CurrentEpoch').value
    current_bond = api.query('Validator', 'Bond').value or 0
    epoch_snapshots = {}
    for k, v in api.query_map('Validator', 'DelegationSnapshots'):
        # query_map yields a raw tuple of ScaleObj elements; each element needs
        # its own .value to get a plain Python int / SS58 string.
        k_tuple = k.value if hasattr(k, 'value') else k
        epoch = k_tuple[0].value if hasattr(k_tuple[0], 'value') else k_tuple[0]
        op    = k_tuple[1].value if hasattr(k_tuple[1], 'value') else k_tuple[1]
        if epoch == current_epoch:
            snap = v.value if hasattr(v, 'value') else v
            epoch_snapshots[op] = snap

    return (current_block, block_timestamp, vanity_map, all_reputations, all_heartbeats,
            authorities, active_bidders, all_versions, current_epoch, current_bond,
            epoch_snapshots)

def compute_epoch_dropouts(snapshot, bond, managed_validators):
    """
    Given a (epoch, operator) DelegationSnapshot, the current epoch's auction
    bond, and the operator's currently-managed validator set, return the list
    of validators that *could* have entered the epoch but didn't.

    Returns []  if the operator was outbid (no snapshot), at full capacity
    (no slack in the bid to admit another validator at the cutoff bond), or
    if every managed validator made it into the snapshot.
    """
    if not snapshot or not bond:
        return []
    val_amts = snapshot.get('validators') or []
    del_amts = snapshot.get('delegators') or []
    total_bid = sum(a for _, a in val_amts) + sum(a for _, a in del_amts)
    n_admitted = len(val_amts)
    if total_bid // bond <= n_admitted:
        # No room to fit another validator at the cutoff bond — operator is at
        # capacity. Extra managed validators are intentionally on the bench.
        return []
    admitted = {v for v, _ in val_amts}
    return [v for v in managed_validators if v not in admitted]

def _version_tuple(v):
    """Convert a chain-encoded CFE version dict to a comparable (major, minor, patch) tuple."""
    if not v:
        return (0, 0, 0)
    return (v.get('major', 0), v.get('minor', 0), v.get('patch', 0))

def _version_str(t):
    """Render a (major, minor, patch) tuple as 'X.Y.Z' (or '?' if zero)."""
    return f'{t[0]}.{t[1]}.{t[2]}' if t != (0, 0, 0) else '?'

def _spec_version_tuple(spec_version):
    """Decode a runtime spec_version into (major, minor, patch). Chainflip packs
    two decimal digits per component, so 20213 is 2.2.13."""
    return (spec_version // 10000, spec_version // 100 % 100, spec_version % 100)

def _fmt_age(seconds):
    """Format a duration (seconds, may be float) as '2d 6h', '18h 47m', '42m',
    '9m 59s' or '45s', carrying the next unit down only where it still matters."""
    seconds = int(seconds)
    if seconds >= 86400:
        return f'{seconds // 86400}d {seconds % 86400 // 3600}h'
    if seconds >= 3600:
        return f'{seconds // 3600}h {seconds % 3600 // 60}m'
    if seconds >= 600:
        return f'{seconds // 60}m'
    if seconds >= 60:
        return f'{seconds // 60}m {seconds % 60}s'
    return f'{seconds}s'

FLIP_DECIMALS = 10**18

def format_flip(amount):
    """Format a raw FLIP amount with 3 significant digits and k/M suffix."""
    val = amount / FLIP_DECIMALS
    if val >= 1_000_000:
        v, suffix = val / 1_000_000, 'M'
    elif val >= 1_000:
        v, suffix = val / 1_000, 'k'
    else:
        v, suffix = val, ''
    if v >= 100:
        return f'{v:.0f}{suffix}'
    if v >= 10:
        return f'{v:.1f}{suffix}'
    if v >= 1:
        return f'{v:.2f}{suffix}'
    return f'{v:.3f}{suffix}'

def format_flip_whole(amount):
    """Format a raw FLIP amount as whole FLIP with thousands separators. Bids near
    the auction cutoff often differ by less than format_flip's 3 digits show."""
    return f'{amount // FLIP_DECIMALS:,}'

def get_operator_financials(api, operator, validators):
    """Fetch balance, total validator stake, and delegation info for an operator."""
    # Operator balance
    op_bal = api.query('Flip', 'Account', [operator]).value
    operator_balance = op_bal.get('balance', 0)

    # Total stake across managed validators
    total_stake = 0
    for val in validators:
        vbal = api.query('Flip', 'Account', [val]).value
        total_stake += vbal.get('bond', 0)

    # Delegations into this operator
    num_delegators = 0
    total_delegation = 0
    for _, v in api.query_map('Validator', 'DelegationChoice'):
        del_operator, max_bid = v.value
        if del_operator == operator:
            num_delegators += 1
            total_delegation += max_bid

    return {
        'operator_balance': operator_balance,
        'total_stake': total_stake,
        'num_delegators': num_delegators,
        'total_delegation': total_delegation,
    }

def get_managed_validators(api, operator):
    result = api.query('Validator', 'ManagedValidators', [operator])
    return list(result.value or [])

def get_wallet_delegations(api, wallets, operators):
    """
    For each wallet (20-byte raw), look up its delegation choice and on-chain balance.
    Returns {operator_ss58: [(wallet_raw, label, current, upcoming, reward), ...]} for
    only those wallets whose chosen operator is in `operators`.
    """
    if not wallets or not operators:
        return {}

    current_epoch = api.query('Validator', 'CurrentEpoch').value
    operators = set(operators)

    snapshots = {}  # operator -> {delegator_ss58: amount}
    out = {op: [] for op in operators}

    for raw, label in wallets:
        ss58 = eth_to_ss58(raw)
        choice = api.query('Validator', 'DelegationChoice', [ss58]).value
        if not choice:
            continue
        chosen_op, max_bid = choice
        if chosen_op not in operators:
            continue

        if chosen_op not in snapshots:
            snap = api.query('Validator', 'DelegationSnapshots', [current_epoch, chosen_op]).value
            snapshots[chosen_op] = dict(snap['delegators']) if snap else {}

        current = snapshots[chosen_op].get(ss58, 0)
        acc = api.query('Flip', 'Account', [ss58]).value or {}
        balance = acc.get('balance', 0)
        bond    = acc.get('bond', 0)
        # Spendable = balance minus whichever is currently locking funds. After a
        # delegate increase, max_bid > bond and reduces spendable immediately,
        # though bond only updates at the next epoch.
        reward  = max(balance - max(bond, max_bid), 0)

        out[chosen_op].append((raw, label, current, max_bid, reward))

    return out

def _rotation_phase_name(phase):
    """Normalise a rotation phase to its bare variant name. The monitoring RPC
    already reports a plain string; a storage read gives 'Idle' or a
    {variant: payload} dict."""
    if isinstance(phase, dict):
        return next(iter(phase), 'Unknown')
    return str(phase)

def fetch_network_data(api):
    """Gather the global network stats shown by /network."""
    current_block = api.get_block_number(api.get_chain_head())
    block_timestamp = api.query('Timestamp', 'Now').value / 1000  # ms -> seconds

    # One call for epoch index, epoch window, rotation phase and the projected
    # MAB; `min_active_bid` here is the auction re-resolved against live bids,
    # i.e. the cutoff the *next* epoch would have if it resolved right now,
    # whereas Validator::Bond is the bid accepted for the current epoch.
    epoch_state = api.rpc_request('cf_monitoring_epoch_state', [])['result']
    # True for the whole redemption-restricted tail of the epoch, not just while
    # a rotation is actually running. Taken from the chain rather than derived
    # from the percentage below, which only tells us where that tail starts.
    in_auction = bool(api.rpc_request('cf_is_auction_phase', [])['result'])
    auction_state = api.rpc_request('cf_auction_state', [])['result']

    authorities = list(api.query('Validator', 'CurrentAuthorities').value or [])
    heartbeats = {
        str(k): v.value
        for k, v in api.query_map('Reputation', 'LastHeartbeat')
    }
    reputations = {
        str(k): (v.value or {}).get('reputation_points', 0)
        for k, v in api.query_map('Reputation', 'Reputations')
    }
    versions = {
        str(k): _version_tuple(v.value)
        for k, v in api.query_map('Validator', 'NodeCFEVersion')
    }
    # LastRuntimeUpgrade rather than the cached api.runtime_version, which would
    # go stale on this long-lived connection if the chain upgraded under us.
    runtime = api.query('System', 'LastRuntimeUpgrade').value or {}

    return {
        'current_block':    current_block,
        'block_timestamp':  block_timestamp,
        'epoch':            epoch_state['current_epoch_index'],
        'epoch_started_at': epoch_state['current_epoch_started_at'],
        'epoch_duration':   epoch_state['epoch_duration'],
        'rotation_phase':   _rotation_phase_name(epoch_state['rotation_phase']),
        'in_auction':       in_auction,
        'redemption_period_pct': auction_state['redemption_period_as_percentage'],
        'bond':             api.query('Validator', 'Bond').value or 0,
        'projected_mab':    int(epoch_state['min_active_bid'], 16),
        'authorities':      authorities,
        'heartbeats':       heartbeats,
        'reputations':      reputations,
        'versions':         versions,
        'spec_version':     runtime.get('spec_version', 0),
    }

# cf_monitoring_accounts_info takes a bounded list and rejects longer ones as
# invalid params.
ACCOUNTS_INFO_BATCH = 10

def fetch_monitoring_accounts_info(api, accounts, block_hash):
    """Return {account: {'balance': int, 'is_qualified': bool}} for the given
    accounts as of block_hash, from cf_monitoring_accounts_info."""
    out = {}
    for i in range(0, len(accounts), ACCOUNTS_INFO_BATCH):
        batch = accounts[i:i + ACCOUNTS_INFO_BATCH]
        result = api.rpc_request('cf_monitoring_accounts_info', [batch, block_hash])['result']
        for account, info in zip(batch, result):
            out[account] = {'balance': int(info['balance'], 16), 'is_qualified': info['is_qualified']}
    return out

def fetch_auction_data(api):
    """Gather the projected next-epoch auction shown by /auction.

    The auction gives every validator of an operator the same bid: the operator's
    whole pool (its validators' bids plus its delegations) divided by the number of
    validators it runs. While that per-node bid is at or below the cutoff, the
    auction moves the operator's lowest-bidding validator into the pool as a
    delegator, which raises the per-node bid; validators moved this way sit the
    epoch out in reserve. cf_monitoring_simulate_auction runs all of this against
    live bids, but it only reports the operators that win seats, so the pools of
    operators that win nothing are read from cf_account_info instead.

    Every read is pinned to one block, because the seat and reserve counts come
    from comparing the simulation against the active bidder list.
    """
    block_hash = api.get_chain_head()
    current_block = api.get_block_number(block_hash)
    block_timestamp = api.query('Timestamp', 'Now', block_hash=block_hash).value / 1000  # ms -> seconds
    vanity_map = dict(api.query('AccountRoles', 'VanityNames', block_hash=block_hash).value or [])

    sim = api.rpc_request('cf_monitoring_simulate_auction', [block_hash])['result']
    # The winners come sorted by descending bid, so a validator's index is its
    # position in the auction.
    winners = {v: pos for pos, v in enumerate(sim['auction_outcome']['winners'], 1)}
    bond = int(sim['auction_outcome']['bond'], 16)
    seated = sim['operators_info']

    operator_of = {str(k): v.value for k, v in api.query_map('Validator', 'OperatorChoice', block_hash=block_hash)}
    bidders_by_op = {}
    independents = []
    for validator in api.query('Validator', 'ActiveBidder', block_hash=block_hash).value or []:
        op = operator_of.get(validator)
        if op:
            bidders_by_op.setdefault(op, set()).add(validator)
        else:
            independents.append(validator)

    # Bidders the simulation says nothing about: independents, and the validators
    # of operators that won no seats. Their balance and qualification come from
    # the monitoring RPC, which is far faster than decoding Flip::Account storage
    # through substrate-interface.
    unseated = independents + [v for op, b in bidders_by_op.items() if op not in seated for v in b]
    account_info = fetch_monitoring_accounts_info(api, unseated, block_hash)

    entries = []
    for op, bidders in bidders_by_op.items():
        info = seated.get(op)
        if info:
            validators = {v: int(a, 16) for v, a in info['validators'].items()}
            delegators = {d: int(a, 16) for d, a in info['delegators'].items()}
            seats = len(validators)
            reserve = len(bidders & delegators.keys())
            pool = sum(validators.values()) + sum(delegators.values())
            positions = [winners[v] for v in validators]
            entries.append({
                'account': op, 'is_operator': True, 'bid': pool // seats,
                'seats': seats, 'positions': (min(positions), max(positions)), 'reserve': reserve,
                # Bidders that fail keygen qualification (offline, outdated CFE,
                # and so on) are left out of the auction entirely, so they are
                # neither seated nor in the pool as reserve.
                'unqualified': len(bidders) - seats - reserve,
            })
        else:
            qualified = {v for v in bidders if account_info[v]['is_qualified']}
            acct = api.rpc_request('cf_account_info', [op, block_hash])['result']
            node_bids = [int(a, 16) for v, a in acct['managed_validators'].items() if v in qualified]
            if not node_bids:
                entries.append({
                    'account': op, 'is_operator': True, 'bid': 0,
                    'seats': 0, 'positions': None, 'reserve': 0, 'unqualified': len(bidders),
                })
                continue
            pool = sum(node_bids) + sum(int(a, 16) for a in acct['delegators'].values())
            # Moving a validator into the pool as a delegator leaves the pool's
            # total unchanged, so only the node count changes as the auction
            # trims; an operator that won nothing ends up at its best per-node
            # bid, which still falls short of the cutoff.
            nodes = len(node_bids)
            while nodes > 1 and pool // nodes <= bond:
                nodes -= 1
            entries.append({
                'account': op, 'is_operator': True, 'bid': pool // nodes,
                'seats': 0, 'positions': None, 'reserve': len(node_bids),
                'unqualified': len(bidders) - len(qualified),
            })

    if independents:
        max_bids = {str(k): v.value for k, v in api.query_map('Validator', 'ValidatorMaxBid', block_hash=block_hash)}
        min_bid = api.query('Validator', 'MinimumAuctionBid', block_hash=block_hash).value
        for validator in independents:
            balance = account_info[validator]['balance']
            bid = min(balance, max_bids.get(validator, balance))
            # Bids under the minimum are dropped before the auction runs, so
            # these aren't really in contention; many idle independents bid 0.
            if validator not in winners and bid < min_bid:
                continue
            won = validator in winners
            qualified = account_info[validator]['is_qualified']
            entries.append({
                'account': validator, 'is_operator': False, 'bid': bid,
                'seats': int(won), 'positions': (winners[validator],) * 2 if won else None,
                'reserve': int(qualified and not won),
                'unqualified': int(not qualified),
            })

    return {
        'current_block':   current_block,
        'block_timestamp': block_timestamp,
        'next_epoch':      api.query('Validator', 'CurrentEpoch', block_hash=block_hash).value + 1,
        'seats':           len(winners),
        'bond':            bond,
        'vanity_map':      vanity_map,
        'entries':         entries,
    }

def is_online(validator, current_block, all_heartbeats):
    last_hb = all_heartbeats.get(validator)
    if last_hb is None:
        return False
    return (current_block - last_hb) < HEARTBEAT_BLOCK_INTERVAL

# ── Alert logic ───────────────────────────────────────────────────────────────

def compute_validator_severity(state_row):
    """Determine severity for a validator from its stored alert state."""
    if state_row['alert_critical'] or state_row['alert_offline']:
        return 'critical'
    if state_row['alert_alert']:
        return 'alert'
    if state_row['alert_warning']:
        return 'warning'
    return 'ok'

def process_validator(conn, chat_id, operator, validator, online, reputation, now, reminder_interval):
    """
    Update state for one validator, returning a list of (severity, message) alert tuples.
    """
    row = conn.execute(
        'SELECT * FROM validator_state WHERE chat_id=? AND operator=? AND validator=?',
        (chat_id, operator, validator)
    ).fetchone()

    if row is None:
        conn.execute(
            'INSERT INTO validator_state (chat_id, operator, validator, reputation) VALUES (?,?,?,?)',
            (chat_id, operator, validator, reputation)
        )
        conn.commit()
        return []  # No history yet — skip alerting on first poll

    prev_rep         = row['reputation']
    cons_drops       = row['consecutive_drops']
    was_offline      = bool(row['alert_offline'])
    was_warning      = bool(row['alert_warning'])
    was_alert        = bool(row['alert_alert'])
    was_critical     = bool(row['alert_critical'])
    last_reminder    = row['last_reminder']
    ack_offline      = bool(row['ack_offline'])
    ack_critical     = bool(row['ack_critical'])
    last_change_rep  = row['last_change_rep']
    last_change_time = row['last_change_time']

    alerts = []

    # ── Consecutive drops + trend snapshot ──────────────────────────────────
    if reputation != prev_rep:
        last_change_rep  = prev_rep
        last_change_time = now
    if reputation < prev_rep:
        cons_drops += 1
    elif reputation > prev_rep:
        cons_drops = 0
    # If equal, keep cons_drops unchanged

    # ── Compute new alert states ────────────────────────────────────────────

    new_offline = not online

    # Reputation alerts: triggered by consecutive drops + threshold.
    # Stay triggered until rep climbs back above the threshold.
    new_warning = (
        (was_warning  and reputation < REP_WARNING) or
        (cons_drops >= DROPS_WARNING  and reputation < REP_WARNING)
    )
    new_alert = (
        (was_alert    and reputation < REP_ALERT) or
        (cons_drops >= DROPS_ALERT    and reputation < REP_ALERT)
    )
    new_critical = (
        (was_critical and reputation < REP_CRITICAL) or
        (cons_drops >= DROPS_CRITICAL and reputation < REP_CRITICAL)
    )

    # ── Generate transition messages ────────────────────────────────────────

    if new_offline and not was_offline:
        alerts.append(('critical', f'{e("critical")} <b>OFFLINE</b>'))
    elif not new_offline and was_offline:
        alerts.append(('ok', f'{e("ok")} Back <b>ONLINE</b>'))

    if new_critical and not was_critical:
        alerts.append(('critical', f'{e("critical")} Reputation CRITICAL: {reputation} (dropping below {REP_CRITICAL})'))
    elif not new_critical and was_critical:
        alerts.append(('ok', f'{e("ok")} Reputation recovered above {REP_CRITICAL}: {reputation}'))

    if new_alert and not was_alert:
        alerts.append(('alert', f'{e("alert")} Reputation ALERT: {reputation} (dropping below {REP_ALERT})'))
    elif not new_alert and was_alert:
        alerts.append(('ok', f'{e("ok")} Reputation recovered above {REP_ALERT}: {reputation}'))

    if new_warning and not was_warning:
        alerts.append(('warning', f'{e("warning")} Reputation WARNING: {reputation} (dropping below {REP_WARNING})'))
    elif not new_warning and was_warning:
        alerts.append(('ok', f'{e("ok")} Reputation recovered above {REP_WARNING}: {reputation}'))

    # Any transition (on OR off) clears the ack flag for that condition, so a
    # re-escalation isn't silenced by an old acknowledgement.
    if new_offline != was_offline:
        ack_offline = False
    if new_critical != was_critical:
        ack_critical = False

    # ── Reminders for persistent CRITICAL conditions ────────────────────────
    # A condition is remindable only if the user hasn't acknowledged it since
    # the last state change.
    remind_offline  = new_offline  and not ack_offline
    remind_critical = new_critical and not ack_critical
    if (remind_offline or remind_critical) and not alerts and (now - last_reminder) >= reminder_interval:
        if remind_offline:
            alerts.append(('critical', f'{e("critical")} Still <b>OFFLINE</b> (reminder)'))
        if remind_critical:
            alerts.append(('critical', f'{e("critical")} Reputation still CRITICAL: {reputation} (reminder)'))

    if alerts:
        last_reminder = now

    conn.execute('''
        UPDATE validator_state
        SET reputation=?, consecutive_drops=?,
            alert_offline=?, alert_warning=?, alert_alert=?, alert_critical=?,
            last_reminder=?, ack_offline=?, ack_critical=?,
            last_change_rep=?, last_change_time=?
        WHERE chat_id=? AND operator=? AND validator=?
    ''', (
        reputation, cons_drops,
        int(new_offline), int(new_warning), int(new_alert), int(new_critical),
        last_reminder, int(ack_offline), int(ack_critical),
        last_change_rep, last_change_time,
        chat_id, operator, validator
    ))
    conn.commit()

    return alerts

def process_operator_aggregates(conn, chat_id, operator, validator_reps, now, reminder_interval):
    """
    Check aggregate reputation conditions across all validators for an operator.
    Returns list of (severity, message) tuples.
    """
    total = len(validator_reps)
    if total == 0:
        return []

    below_warning  = sum(1 for r in validator_reps if r < REP_WARNING)
    below_alert    = sum(1 for r in validator_reps if r < REP_ALERT)

    new_alert_agg    = below_warning > total / 2
    new_critical_agg = below_alert   > total / 2

    row = conn.execute(
        'SELECT * FROM operator_state WHERE chat_id=? AND operator=?',
        (chat_id, operator)
    ).fetchone()

    if row is None:
        conn.execute(
            'INSERT INTO operator_state (chat_id, operator, alert_alert_agg, alert_critical_agg) VALUES (?,?,?,?)',
            (chat_id, operator, int(new_alert_agg), int(new_critical_agg))
        )
        conn.commit()
        return []

    was_alert_agg    = bool(row['alert_alert_agg'])
    was_critical_agg = bool(row['alert_critical_agg'])
    last_reminder    = row['last_reminder']
    ack_critical_agg = bool(row['ack_critical_agg'])

    alerts = []

    if new_critical_agg and not was_critical_agg:
        alerts.append(('critical', f'{e("critical")} <b>Aggregate CRITICAL</b>: {below_alert}/{total} validators below {REP_ALERT}'))
    elif not new_critical_agg and was_critical_agg:
        alerts.append(('ok', f'{e("ok")} Aggregate recovered: fewer than half below {REP_ALERT}'))

    if new_alert_agg and not was_alert_agg:
        alerts.append(('alert', f'{e("alert")} <b>Aggregate ALERT</b>: {below_warning}/{total} validators below {REP_WARNING}'))
    elif not new_alert_agg and was_alert_agg:
        alerts.append(('ok', f'{e("ok")} Aggregate recovered: fewer than half below {REP_WARNING}'))

    # Any transition clears the ack so re-escalations aren't silenced.
    if new_critical_agg != was_critical_agg:
        ack_critical_agg = False

    # Reminder for persistent critical aggregate (only if not acknowledged).
    if new_critical_agg and not ack_critical_agg and not alerts and (now - last_reminder) >= reminder_interval:
        alerts.append(('critical', f'{e("critical")} Still aggregate CRITICAL: {below_alert}/{total} below {REP_ALERT} (reminder)'))

    if alerts:
        last_reminder = now

    conn.execute('''
        UPDATE operator_state
        SET alert_alert_agg=?, alert_critical_agg=?, last_reminder=?, ack_critical_agg=?
        WHERE chat_id=? AND operator=?
    ''', (int(new_alert_agg), int(new_critical_agg), last_reminder, int(ack_critical_agg), chat_id, operator))
    conn.commit()

    return alerts

# ── Status message builder ────────────────────────────────────────────────────

def format_wallet_line(raw, label, current, upcoming, reward):
    """Format one wallet delegation sub-line."""
    name = label or wallet_short(raw)
    cur_s = format_flip(current)
    delta = upcoming - current
    if delta != 0:
        sign = '+' if delta > 0 else '-'
        head = f'{cur_s} ({sign}{format_flip(abs(delta))} pending) FLIP delegated'
    else:
        head = f'{cur_s} FLIP delegated'
    parts = [head]
    if reward > 0:
        parts.append(f'+{format_flip(reward)} claimable')
    return f'        👉 {name}: {", ".join(parts)}'

def build_status_message_for_user(conn, chat_id, api_data, operator_validators, vanity_map, operator_financials, wallet_delegations=None):
    """Return (severity, html_message, pending_acks), where pending_acks lists
    the display names of critical subjects the user hasn't acknowledged yet
    (acknowledged ones are marked 🔕 in the message instead)."""
    wallet_delegations = wallet_delegations or {}
    current_block, block_timestamp, _, all_reputations, all_heartbeats, authorities, active_bidders, all_versions, _, _, _ = api_data

    # Highest CFE version reported by any of this user's monitored validators.
    # Validators below this in any chain section are flagged as outdated.
    monitored = {v for vs in operator_validators.values() for v in vs}
    max_version = max(
        (all_versions.get(v, (0, 0, 0)) for v in monitored),
        default=(0, 0, 0),
    )

    if not operator_validators:
        return 'ok', f'{e("ok")} You have no operators registered. Use /register &lt;operator&gt; to add one.', []

    all_operator_severities = []
    sections = []
    pending_acks = []

    for operator, validators in operator_validators.items():
        val_lines = []
        val_severities = []

        for validator in sorted(validators, key=lambda v: vanity_map.get(v, v)):
            name = vanity_map.get(validator, short_addr(validator))
            rep = all_reputations.get(validator, 0)
            online = is_online(validator, current_block, all_heartbeats)

            row = conn.execute(
                'SELECT * FROM validator_state WHERE chat_id=? AND operator=? AND validator=?',
                (chat_id, operator, validator)
            ).fetchone()

            if row:
                severity = compute_validator_severity(row)
            else:
                severity = 'ok' if online else 'critical'

            ack_tail = ''
            if row and (row['alert_offline'] or row['alert_critical']):
                if ((row['alert_offline'] and not row['ack_offline'])
                        or (row['alert_critical'] and not row['ack_critical'])):
                    pending_acks.append(name)
                else:
                    ack_tail = ' 🔕'

            version = all_versions.get(validator, (0, 0, 0))
            outdated = version != (0, 0, 0) and version < max_version
            if outdated:
                severity = worst(severity, 'warning')

            val_severities.append(severity)
            link = f'<a href="{SCAN_VALIDATOR}/{validator}">{name}</a>'
            role = ''
            if validator not in authorities:
                role = '🌱 ' if validator in active_bidders else '💤 '

            trend_tail = ''
            if row and rep < REP_MAX and row['last_change_rep'] is not None:
                last_rep = row['last_change_rep']
                last_time = row['last_change_time']
                if rep != last_rep and last_time is not None:
                    delta = rep - last_rep
                    age = _fmt_age(time.time() - last_time)
                    body = f'{delta:+d} since {age} ago'
                    trend_tail = f', <b>{body}</b>' if delta < 0 else f', {body}'

            ver_tail = f', CFE {_version_str(version)}'
            if outdated:
                ver_tail += ' <i>(outdated)</i>'
            val_lines.append(f'    {e(severity)} {role}{link}{ack_tail} (rep: {rep}{trend_tail}{ver_tail})')

        op_severity = worst(*val_severities) if val_severities else 'ok'

        op_row = conn.execute(
            'SELECT alert_alert_agg, alert_critical_agg, ack_critical_agg FROM operator_state WHERE chat_id=? AND operator=?',
            (chat_id, operator)
        ).fetchone()
        agg_ack_tail = ''
        if op_row:
            if op_row['alert_critical_agg']:
                op_severity = worst(op_severity, 'critical')
                if op_row['ack_critical_agg']:
                    agg_ack_tail = ' 🔕'
                else:
                    op_name = vanity_map.get(operator) or short_addr(operator)
                    pending_acks.append(f'{op_name} aggregate')
            elif op_row['alert_alert_agg']:
                op_severity = worst(op_severity, 'alert')

        all_operator_severities.append(op_severity)
        fin = operator_financials.get(operator, {})
        num_auth = sum(1 for v in validators if v in authorities)
        num_bidding = sum(1 for v in validators if v in active_bidders and v not in authorities)
        num_idle = len(validators) - num_auth - num_bidding
        stake_parts = [f'{num_auth} active']
        if num_bidding:
            stake_parts.append(f'{num_bidding} 🌱 bidding')
        if num_idle:
            stake_parts.append(f'{num_idle} 💤')
        fin_lines = [
            f'    💰 Balance: {format_flip(fin.get("operator_balance", 0))} FLIP',
            f'    ⚡ Stake: {format_flip(fin.get("total_stake", 0))} FLIP ({", ".join(stake_parts)})',
            f'    🤝 Delegations: {format_flip(fin.get("total_delegation", 0))} FLIP ({fin.get("num_delegators", 0)} delegators)',
        ]
        for raw, label, current, upcoming, reward in wallet_delegations.get(operator, []):
            fin_lines.append(format_wallet_line(raw, label, current, upcoming, reward))
        sections.append(
            f'{e(op_severity)} {op_link(operator, vanity_map)}{agg_ack_tail}\n' +
            '\n'.join(fin_lines) + '\n' +
            '\n'.join(val_lines)
        )

    global_severity = worst(*all_operator_severities) if all_operator_severities else 'ok'
    body = '\n\n'.join(sections)
    msg = f'{e(global_severity)} <b>Chainflip Validator Status</b> (block {current_block}, {relative_time(block_timestamp)})\n\n{body}'
    return global_severity, msg, pending_acks

def reputation_band(reputation):
    """Bucket a reputation into a /network display band, using the same
    thresholds (and the same `< threshold` convention) as the alerts. 'dead' is
    a subdivision of critical, not a severity — don't feed it to worst()."""
    if reputation < REP_DEAD:
        return 'dead'
    if reputation < REP_CRITICAL:
        return 'critical'
    if reputation < REP_ALERT:
        return 'alert'
    if reputation < REP_WARNING:
        return 'warning'
    return 'ok'

def build_network_message(data):
    """Render the global network overview as an HTML message."""
    authorities = data['authorities']
    total = len(authorities)
    online = sum(1 for v in authorities
                 if is_online(v, data['current_block'], data['heartbeats']))

    elapsed = data['current_block'] - data['epoch_started_at']
    duration = data['epoch_duration']
    remaining = max(duration - elapsed, 0)
    pct = 100 * elapsed / duration if duration else 0

    # The auction phase occupies the tail of the epoch, beginning once
    # redemption_period_as_percentage of it has elapsed. Progress through the
    # epoch and progress through the current phase are quite different numbers,
    # so report the phase's own alongside its name.
    auction_start = duration * data['redemption_period_pct'] // 100
    phase_pct = None
    if 0 < auction_start < duration:
        if data['in_auction'] and elapsed >= auction_start:
            phase_pct = 100 * (elapsed - auction_start) / (duration - auction_start)
        elif not data['in_auction'] and elapsed < auction_start:
            phase_pct = 100 * elapsed / auction_start
    phase_tail = f' ({phase_pct:.0f}% through)' if phase_pct is not None else ''

    def countdown(label, blocks):
        return f'    ⏳ Time to {label}: {blocks} blocks (~{_fmt_age(blocks * BLOCK_SECONDS)})'

    # Countdowns to the transitions still ahead in this epoch. Mid-rotation
    # there is no scheduled next transition to count down to.
    countdowns = []
    if data['rotation_phase'] == 'Idle':
        if not data['in_auction'] and elapsed < auction_start:
            countdowns.append(countdown('auction', auction_start - elapsed))
        countdowns.append(countdown('rotation', remaining))

    if data['rotation_phase'] != 'Idle':
        # A rotation has no fixed length, so there's no progress to report.
        phase = f'🔄 rotating — {data["rotation_phase"]}'
    elif data['in_auction']:
        phase = f'📊 auction phase{phase_tail}'
    else:
        phase = f'🌴 pre-auction phase{phase_tail}'

    reps = [data['reputations'].get(v, 0) for v in authorities]
    avg = sum(reps) / len(reps) if reps else 0
    rep_counts = Counter(reputation_band(r) for r in reps)
    # Descending bands, labelled from the thresholds so the two stay in step.
    rep_bands = [
        ('ok',       f'{REP_WARNING}+'),
        ('warning',  f'{REP_ALERT} to {REP_WARNING - 1}'),
        ('alert',    f'{REP_CRITICAL} to {REP_ALERT - 1}'),
        ('critical', f'{REP_DEAD} to {REP_CRITICAL - 1}'),
        ('dead',     f'≤{REP_DEAD - 1}'),
    ]

    lines = [
        f'🌐 <b>Chainflip Network</b> (block {data["current_block"]}, {relative_time(data["block_timestamp"])})',
        '',
        f'<b>Epoch {data["epoch"]}</b> — {phase}',
        f'    ⏱ {pct:.0f}% through epoch',
        *countdowns,
        f'    💰 Accepted bid: {format_flip(data["bond"])} FLIP',
        f'    📈 Projected next MAB: {format_flip(data["projected_mab"])} FLIP',
        f'    {e("ok") if online == total else e("warning")} Authorities: {online}/{total} online',
        '',
        f'<b>Reputation</b> (average {avg:.0f} of {REP_MAX})',
        *(f'    {e(band)} {label}: {rep_counts[band]}' for band, label in rep_bands),
        '',
        '<b>CFE versions</b>',
    ]

    ver_counts = Counter(data['versions'].get(v, (0, 0, 0)) for v in authorities)
    for version, count in sorted(ver_counts.items(), reverse=True):
        share = 100 * count / total if total else 0
        lines.append(f'    {_version_str(version)}: {count} ({share:.0f}%)')

    lines.append('')
    lines.append(f'<b>Runtime</b>: {_version_str(_spec_version_tuple(data["spec_version"]))}')
    return '\n'.join(lines)

def _plural(count, noun):
    return f'{count} {noun}' if count == 1 else f'{count} {noun}s'

def build_auction_message(data):
    """Render the projected auction as an HTML message: one line per operator (or
    independent validator), sorted by the bid each of its nodes makes, in the form
    `[first-last] bid×seats — name`, where first-last are the auction positions
    its seated nodes take."""
    vanity_map = data['vanity_map']
    entries = sorted(data['entries'], key=lambda x: x['bid'], reverse=True)

    lines = [
        f'📊 <b>Projected Auction for Epoch {data["next_epoch"]}</b> (block {data["current_block"]}, {relative_time(data["block_timestamp"])})',
        '',
        f'{data["seats"]} seats, projected MAB {format_flip_whole(data["bond"])} FLIP',
        '<i>[Positions] per-node bid (FLIP) × nodes in auction</i>',
        '',
    ]
    for x in entries:
        account = x['account']
        scan = SCAN_OPERATOR if x['is_operator'] else SCAN_VALIDATOR
        name = f'<a href="{scan}/{account}">{vanity_map.get(account) or short_addr(account)}</a>'
        if not x['is_operator']:
            name += ' (independent)'
        line = ''
        if x['positions']:
            first, last = x['positions']
            line = f'[{first}] ' if first == last else f'[{first}-{last}] '
        line += f'{format_flip_whole(x["bid"])}×{x["seats"]} — {name}'
        if x['reserve']:
            line += f', +{_plural(x["reserve"], "reserve node")}'
        if x['unqualified']:
            line += f', +{_plural(x["unqualified"], "unqualified node")}'
        lines.append(line)
    return '\n'.join(lines)

# ── Monitor loop ──────────────────────────────────────────────────────────────

async def monitor_loop(app, conn, api, poll_interval, reminder_interval):
    log.info('Monitor loop started.')
    try:
        while True:
            try:
                await asyncio.get_event_loop().run_in_executor(
                    None, lambda: run_poll(app, conn, api, reminder_interval)
                )
            except Exception as e:
                log.error(f'Monitor poll error: {e}', exc_info=True)
            await asyncio.sleep(poll_interval)
    except asyncio.CancelledError:
        log.info('Monitor loop stopped.')

def run_poll(app, conn, api, reminder_interval):
    now = time.time()

    subs = conn.execute('SELECT DISTINCT chat_id, operator FROM subscriptions').fetchall()
    if not subs:
        return

    (current_block, block_timestamp, vanity_map, all_reputations, all_heartbeats,
     _, _, _, current_epoch, current_bond, epoch_snapshots) = fetch_chain_data(api)

    operator_validators_cache = {}

    for sub in subs:
        chat_id  = sub['chat_id']
        operator = sub['operator']

        if operator not in operator_validators_cache:
            operator_validators_cache[operator] = get_managed_validators(api, operator)
        validators = operator_validators_cache[operator]

        chat_alerts = []  # (severity, validator_name, validator_address, message)
        validator_reps = []

        for validator in validators:
            name = vanity_map.get(validator, short_addr(validator))
            rep = all_reputations.get(validator, 0)
            online = is_online(validator, current_block, all_heartbeats)
            validator_reps.append(rep)

            val_alerts = process_validator(
                conn, chat_id, operator, validator,
                online, rep, now, reminder_interval
            )
            for severity, msg in val_alerts:
                chat_alerts.append((severity, name, validator, msg))

        agg_alerts = process_operator_aggregates(
            conn, chat_id, operator, validator_reps, now, reminder_interval
        )
        for severity, msg in agg_alerts:
            chat_alerts.append((severity, None, None, msg))

        # ── Epoch-dropout check (one-shot per epoch transition) ──────────────
        last_checked_row = conn.execute(
            'SELECT last_checked_epoch FROM subscriptions WHERE chat_id=? AND operator=?',
            (chat_id, operator)
        ).fetchone()
        last_checked = last_checked_row['last_checked_epoch'] if last_checked_row else None
        if last_checked is None:
            # First time seeing this subscription: anchor at current epoch so we
            # don't retro-alert about whatever happened before the bot was set up.
            conn.execute(
                'UPDATE subscriptions SET last_checked_epoch=? WHERE chat_id=? AND operator=?',
                (current_epoch, chat_id, operator)
            )
            conn.commit()
        elif current_epoch > last_checked:
            snap = epoch_snapshots.get(operator)
            for vid in compute_epoch_dropouts(snap, current_bond, validators):
                vname = vanity_map.get(vid, short_addr(vid))
                chat_alerts.append((
                    'alert', vname, vid,
                    f'{e("alert")} Failed to enter epoch {current_epoch} '
                    'despite operator having delegated funds to support it — investigate',
                ))
            conn.execute(
                'UPDATE subscriptions SET last_checked_epoch=? WHERE chat_id=? AND operator=?',
                (current_epoch, chat_id, operator)
            )
            conn.commit()

        # Determine the actual current severity by examining stored alert state,
        # not just whether any transitions happened this poll.
        current_severity = _current_severity(conn, chat_id, operator)

        if not chat_alerts:
            # Nothing transitioned this poll — only send "All good" if the
            # stored state is actually clear AND we haven't already said so.
            prev_severity = _get_last_severity(conn, chat_id, operator)
            if current_severity == 'ok' and prev_severity != 'ok':
                _set_last_severity(conn, chat_id, operator, 'ok')
                msg = f'{e("ok")} <b>All good</b> — {op_link(operator, vanity_map)}: all validators healthy (block {current_block}, {relative_time(block_timestamp)})'
                asyncio.run_coroutine_threadsafe(
                    app.bot.send_message(
                        chat_id=chat_id, text=msg,
                        parse_mode=ParseMode.HTML,
                    ),
                    app.bot_data['loop'],
                )
            continue

        global_severity = worst(current_severity, *[s for s, _, _, _ in chat_alerts])
        # Persist the underlying stored severity, NOT the worst-of message
        # severity. One-shot alerts (e.g. epoch dropouts) elevate this poll's
        # message header but shouldn't trigger an "All good" follow-up next
        # poll just because they happened.
        _set_last_severity(conn, chat_id, operator, current_severity)

        # A message whose alerts are *all* recoveries still carries the overall
        # severity, which can be critical because of some unrelated validator.
        # Mark it so good news is distinguishable at a glance from a fresh
        # failure; a message that also carries new bad news stays unmarked so
        # the marker never softens it.
        recovery = all(s == 'ok' for s, _, _, _ in chat_alerts)
        prefix = e('recovery') if recovery else ''

        lines = [f'{prefix}{e(global_severity)} <b>Chainflip Alert</b> — {op_link(operator, vanity_map)} (block {current_block}, {relative_time(block_timestamp)})\n']

        # Track critical-severity subjects so we can offer an ack button for
        # each; a single button per validator (acks both offline + rep-crit),
        # plus one for aggregate-critical if that fired.
        critical_validators = {}   # validator_addr -> display name
        aggregate_critical = False

        for severity, name, validator, msg in chat_alerts:
            if name and validator:
                link = f'<a href="{SCAN_VALIDATOR}/{validator}">{name}</a>'
                lines.append(f'{link}: {msg}')
            else:
                lines.append(msg)
            if severity == 'critical':
                if validator:
                    critical_validators.setdefault(validator, name or short_addr(validator))
                elif name is None:
                    aggregate_critical = True

        buttons = [
            [InlineKeyboardButton(f'🔕 Ack {name}', callback_data=f'ackv:{validator}')]
            for validator, name in sorted(critical_validators.items(), key=lambda kv: kv[1])
        ]
        if aggregate_critical:
            buttons.append([InlineKeyboardButton('🔕 Ack aggregate',
                                                 callback_data=f'ackop:{operator}')])
        reply_markup = InlineKeyboardMarkup(buttons) if buttons else None

        asyncio.run_coroutine_threadsafe(
            app.bot.send_message(
                chat_id=chat_id,
                text='\n'.join(lines),
                parse_mode=ParseMode.HTML,
                disable_web_page_preview=True,
                reply_markup=reply_markup,
            ),
            app.bot_data['loop'],
        )

def _current_severity(conn, chat_id, operator):
    """Determine the current severity from stored alert state (not transitions)."""
    severity = 'ok'
    val_rows = conn.execute(
        '''SELECT alert_offline, alert_warning, alert_alert, alert_critical
           FROM validator_state WHERE chat_id=? AND operator=?''',
        (chat_id, operator)
    ).fetchall()
    for row in val_rows:
        if row['alert_offline'] or row['alert_critical']:
            return 'critical'
        if row['alert_alert']:
            severity = worst(severity, 'alert')
        elif row['alert_warning']:
            severity = worst(severity, 'warning')

    op_row = conn.execute(
        'SELECT alert_alert_agg, alert_critical_agg FROM operator_state WHERE chat_id=? AND operator=?',
        (chat_id, operator)
    ).fetchone()
    if op_row:
        if op_row['alert_critical_agg']:
            return 'critical'
        if op_row['alert_alert_agg']:
            severity = worst(severity, 'alert')

    return severity

def _get_last_severity(conn, chat_id, operator):
    row = conn.execute(
        'SELECT last_severity FROM subscriptions WHERE chat_id=? AND operator=?',
        (chat_id, operator)
    ).fetchone()
    return row['last_severity'] if row else 'ok'

def _set_last_severity(conn, chat_id, operator, severity):
    conn.execute(
        'UPDATE subscriptions SET last_severity=? WHERE chat_id=? AND operator=?',
        (severity, chat_id, operator)
    )
    conn.commit()

# ── Telegram command handlers ─────────────────────────────────────────────────

async def cmd_start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(
        '👋 <b>Chainflip Validator Monitor</b>\n\n'
        'Commands:\n'
        '/register &lt;operator_address&gt; — monitor an operator\n'
        '/unregister — stop monitoring an operator\n'
        '/wallet &lt;0x… address&gt; [label] — register a delegator wallet to track\n'
        '/unwallet — remove a registered wallet\n'
        '/status — show current validator status\n'
        '/network — show global network statistics\n'
        '/auction — show the projected next-epoch auction',
        parse_mode=ParseMode.HTML,
    )

async def _do_register(message, conn, operator):
    """Shared registration logic."""
    chat_id = message.chat_id
    operator = operator.strip()

    if not (operator.startswith('cF') and len(operator) == 49):
        await message.reply_text('⚠️ That doesn\'t look like a valid Chainflip address (should start with cF and be 49 characters).')
        return

    existing = conn.execute(
        'SELECT 1 FROM subscriptions WHERE chat_id=? AND operator=?', (chat_id, operator)
    ).fetchone()
    if existing:
        await message.reply_text(f'You are already monitoring <code>{operator}</code>.', parse_mode=ParseMode.HTML)
        return

    conn.execute('INSERT INTO subscriptions (chat_id, operator) VALUES (?,?)', (chat_id, operator))
    conn.commit()
    await message.reply_text(
        f'✅ Now monitoring operator <code>{operator}</code>.\nUse /status to see current state.',
        parse_mode=ParseMode.HTML,
    )

async def cmd_register(update: Update, context: ContextTypes.DEFAULT_TYPE):
    conn = context.bot_data['conn']

    if not context.args:
        await update.message.reply_text(
            'Please enter the operator address:',
            reply_markup=ForceReply(input_field_placeholder='cF...'),
        )
        return

    await _do_register(update.message, conn, context.args[0])

async def handle_force_reply(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Route a ForceReply response back to the matching prompt's handler."""
    conn = context.bot_data['conn']
    prompt = (update.message.reply_to_message.text or '') if update.message.reply_to_message else ''
    if prompt.startswith('Please enter the wallet address'):
        await _do_wallet_add(update.message, conn, update.message.text)
    elif prompt.startswith('Please enter the operator address'):
        await _do_register(update.message, conn, update.message.text)

async def cmd_unregister(update: Update, context: ContextTypes.DEFAULT_TYPE):
    conn = context.bot_data['conn']
    chat_id = update.effective_chat.id

    subs = conn.execute(
        'SELECT operator FROM subscriptions WHERE chat_id=?', (chat_id,)
    ).fetchall()

    if not subs:
        await update.message.reply_text('You have no operators registered.')
        return

    api = context.bot_data['api']
    vanity_map = dict(api.query('AccountRoles', 'VanityNames').value or [])

    buttons = []
    for row in subs:
        op = row['operator']
        name = vanity_map.get(op)
        label = f'❌ {name} ({short_addr(op)})' if name else f'❌ {short_addr(op)}'
        buttons.append([InlineKeyboardButton(label, callback_data=f'unreg:{op}')])

    await update.message.reply_text(
        'Select an operator to unregister:',
        reply_markup=InlineKeyboardMarkup(buttons),
    )

async def callback_unregister(update: Update, context: ContextTypes.DEFAULT_TYPE):
    conn = context.bot_data['conn']
    query = update.callback_query
    await query.answer()

    chat_id = query.message.chat_id
    operator = query.data.removeprefix('unreg:')

    conn.execute('DELETE FROM subscriptions WHERE chat_id=? AND operator=?', (chat_id, operator))
    conn.execute('DELETE FROM validator_state WHERE chat_id=? AND operator=?', (chat_id, operator))
    conn.execute('DELETE FROM operator_state WHERE chat_id=? AND operator=?', (chat_id, operator))
    conn.commit()

    await query.edit_message_text(f'✅ Unregistered operator <code>{operator}</code>.', parse_mode=ParseMode.HTML)

async def _do_wallet_add(message, conn, text):
    """Shared wallet-registration logic. `text` is the user-supplied '<addr> [label]'."""
    chat_id = message.chat_id
    parts = text.strip().split(maxsplit=1)
    addr_s = parts[0] if parts else ''
    label = parts[1].strip() if len(parts) > 1 else None

    raw = parse_eth_addr(addr_s)
    if raw is None:
        await message.reply_text(
            '⚠️ That doesn\'t look like a valid ETH address (should start with 0x and be 42 chars).'
        )
        return

    existing = conn.execute(
        'SELECT label FROM wallets WHERE chat_id=? AND wallet=?', (chat_id, raw)
    ).fetchone()
    if existing:
        if label and existing['label'] != label:
            conn.execute(
                'UPDATE wallets SET label=? WHERE chat_id=? AND wallet=?',
                (label, chat_id, raw),
            )
            conn.commit()
            await message.reply_text(
                f'✅ Updated label for <code>{wallet_display(raw)}</code> to <b>{label}</b>.',
                parse_mode=ParseMode.HTML,
            )
        else:
            await message.reply_text(
                f'You already have <code>{wallet_display(raw)}</code> registered.',
                parse_mode=ParseMode.HTML,
            )
        return

    conn.execute(
        'INSERT INTO wallets (chat_id, wallet, label) VALUES (?,?,?)',
        (chat_id, raw, label),
    )
    conn.commit()
    name = f' as <b>{label}</b>' if label else ''
    await message.reply_text(
        f'✅ Registered wallet <code>{wallet_display(raw)}</code>{name}.',
        parse_mode=ParseMode.HTML,
    )

async def cmd_wallet(update: Update, context: ContextTypes.DEFAULT_TYPE):
    conn = context.bot_data['conn']
    if not context.args:
        await update.message.reply_text(
            'Please enter the wallet address (optionally followed by a label):',
            reply_markup=ForceReply(input_field_placeholder='0x… [label]'),
        )
        return
    await _do_wallet_add(update.message, conn, ' '.join(context.args))

async def cmd_unwallet(update: Update, context: ContextTypes.DEFAULT_TYPE):
    conn = context.bot_data['conn']
    chat_id = update.effective_chat.id

    rows = conn.execute(
        'SELECT wallet, label FROM wallets WHERE chat_id=?', (chat_id,)
    ).fetchall()

    if not rows:
        await update.message.reply_text('You have no wallets registered.')
        return

    buttons = []
    for row in rows:
        raw = bytes(row['wallet'])
        label = row['label']
        display = f'❌ {label} ({wallet_short(raw)})' if label else f'❌ {wallet_short(raw)}'
        buttons.append([InlineKeyboardButton(display, callback_data=f'unwal:{raw.hex()}')])

    await update.message.reply_text(
        'Select a wallet to unregister:',
        reply_markup=InlineKeyboardMarkup(buttons),
    )

async def callback_unwallet(update: Update, context: ContextTypes.DEFAULT_TYPE):
    conn = context.bot_data['conn']
    query = update.callback_query
    await query.answer()

    chat_id = query.message.chat_id
    raw = bytes.fromhex(query.data.removeprefix('unwal:'))

    conn.execute('DELETE FROM wallets WHERE chat_id=? AND wallet=?', (chat_id, raw))
    conn.commit()

    await query.edit_message_text(
        f'✅ Unregistered wallet <code>{wallet_display(raw)}</code>.',
        parse_mode=ParseMode.HTML,
    )

async def callback_ack_validator(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Acknowledge current critical conditions (offline and/or rep-critical) for
    one specific validator. Silences reminders until the condition transitions."""
    conn = context.bot_data['conn']
    query = update.callback_query
    validator = query.data.removeprefix('ackv:')
    chat_id = query.message.chat_id
    conn.execute('''
        UPDATE validator_state
        SET ack_offline  = alert_offline,
            ack_critical = alert_critical
        WHERE chat_id=? AND validator=?
    ''', (chat_id, validator))
    conn.commit()
    await query.answer('Acknowledged — reminders silenced until state changes')

async def callback_ack_aggregate(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Acknowledge the aggregate-critical condition for one operator."""
    conn = context.bot_data['conn']
    query = update.callback_query
    operator = query.data.removeprefix('ackop:')
    chat_id = query.message.chat_id
    conn.execute('''
        UPDATE operator_state
        SET ack_critical_agg = alert_critical_agg
        WHERE chat_id=? AND operator=?
    ''', (chat_id, operator))
    conn.commit()
    await query.answer('Acknowledged — reminders silenced until state changes')

async def callback_ack_all(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Acknowledge every currently-critical condition in this chat. The button
    label lists the subjects that were pending when /status was built; anything
    that went critical since is swept up too, which is harmless — acks only
    silence reminders, never the initial alert."""
    conn = context.bot_data['conn']
    query = update.callback_query
    chat_id = query.message.chat_id
    cur = conn.execute('''
        UPDATE validator_state
        SET ack_offline  = alert_offline,
            ack_critical = alert_critical
        WHERE chat_id=? AND ((alert_offline AND NOT ack_offline)
                             OR (alert_critical AND NOT ack_critical))
    ''', (chat_id,))
    acked = cur.rowcount
    cur = conn.execute('''
        UPDATE operator_state
        SET ack_critical_agg = alert_critical_agg
        WHERE chat_id=? AND alert_critical_agg AND NOT ack_critical_agg
    ''', (chat_id,))
    acked += cur.rowcount
    conn.commit()
    await query.answer(f'Acknowledged {acked} — reminders silenced until state changes')
    await query.edit_message_reply_markup(reply_markup=None)

async def cmd_status(update: Update, context: ContextTypes.DEFAULT_TYPE):
    conn    = context.bot_data['conn']
    api     = context.bot_data['api']
    chat_id = update.effective_chat.id

    subs = conn.execute(
        'SELECT operator FROM subscriptions WHERE chat_id=?', (chat_id,)
    ).fetchall()

    if not subs:
        await update.message.reply_text('You have no operators registered. Use /register &lt;operator&gt;.', parse_mode=ParseMode.HTML)
        return

    placeholder = await update.message.reply_text('⏳ Fetching chain data...')

    try:
        api_data = await asyncio.get_event_loop().run_in_executor(None, fetch_chain_data, api)
        _, _, vanity_map, _, _, _, _, _, _, _, _ = api_data

        operator_validators = {}
        operator_financials = {}
        for sub in subs:
            op = sub['operator']
            validators = await asyncio.get_event_loop().run_in_executor(
                None, get_managed_validators, api, op
            )
            operator_validators[op] = validators
            operator_financials[op] = await asyncio.get_event_loop().run_in_executor(
                None, get_operator_financials, api, op, validators
            )

        wallets = conn.execute(
            'SELECT wallet, label FROM wallets WHERE chat_id=?', (chat_id,)
        ).fetchall()
        wallet_pairs = [(bytes(w['wallet']), w['label']) for w in wallets]
        wallet_delegations = await asyncio.get_event_loop().run_in_executor(
            None, get_wallet_delegations, api, wallet_pairs, list(operator_validators.keys())
        )

        _, msg, pending_acks = build_status_message_for_user(
            conn, chat_id, api_data, operator_validators, vanity_map, operator_financials,
            wallet_delegations,
        )
        reply_markup = None
        if pending_acks:
            # Keep the button label from growing unbounded with the watch list.
            names = pending_acks[:ACK_BUTTON_NAMES]
            if len(pending_acks) > ACK_BUTTON_NAMES:
                names.append(f'+{len(pending_acks) - ACK_BUTTON_NAMES} more')
            reply_markup = InlineKeyboardMarkup([[InlineKeyboardButton(
                f'🔕 Ack {", ".join(names)}', callback_data='ackall',
            )]])
        await placeholder.edit_text(msg, parse_mode=ParseMode.HTML,
                                    disable_web_page_preview=True,
                                    reply_markup=reply_markup)

    except Exception as ex:
        log.error(f'Status error: {ex}', exc_info=True)
        await placeholder.edit_text(f'⚠️ Error fetching status: {ex}')

async def cmd_network(update: Update, context: ContextTypes.DEFAULT_TYPE):
    api = context.bot_data['api']

    placeholder = await update.message.reply_text('⏳ Fetching chain data...')

    try:
        data = await asyncio.get_event_loop().run_in_executor(None, fetch_network_data, api)
        await placeholder.edit_text(build_network_message(data), parse_mode=ParseMode.HTML,
                                    disable_web_page_preview=True)
    except Exception as ex:
        log.error(f'Network error: {ex}', exc_info=True)
        await placeholder.edit_text(f'⚠️ Error fetching network stats: {ex}')

async def cmd_auction(update: Update, context: ContextTypes.DEFAULT_TYPE):
    api = context.bot_data['api']

    placeholder = await update.message.reply_text('⏳ Simulating auction...')

    try:
        data = await asyncio.get_event_loop().run_in_executor(None, fetch_auction_data, api)
        await placeholder.edit_text(build_auction_message(data), parse_mode=ParseMode.HTML,
                                    disable_web_page_preview=True)
    except Exception as ex:
        log.error(f'Auction error: {ex}', exc_info=True)
        await placeholder.edit_text(f'⚠️ Error simulating auction: {ex}')

# ── Main ──────────────────────────────────────────────────────────────────────

def main():
    config_path = Path(sys.argv[1]) if len(sys.argv) > 1 else Path(__file__).with_suffix('.toml')
    if not config_path.exists():
        print(f'Error: config file not found: {config_path}', file=sys.stderr)
        sys.exit(1)

    with open(config_path, 'rb') as f:
        config = tomllib.load(f)

    bot_token         = config['telegram']['bot_token']
    endpoint          = config['chainflip']['node_endpoint']
    poll_interval     = config['monitoring']['poll_interval_seconds']
    reminder_interval = config['monitoring']['reminder_interval_seconds']

    emoji_cfg = config.get('emoji', {})
    EMOJI['ok']       = emoji_cfg.get('ok',       '🟢')
    EMOJI['warning']  = emoji_cfg.get('warning',  '🟡')
    EMOJI['alert']    = emoji_cfg.get('alert',    '🟠')
    EMOJI['critical'] = emoji_cfg.get('critical', '🔴')
    EMOJI['recovery'] = emoji_cfg.get('recovery', '✅')
    EMOJI['dead']     = emoji_cfg.get('dead',     '💀')

    if not bot_token:
        print('Error: telegram.bot_token must be set in config.', file=sys.stderr)
        sys.exit(1)

    db_path = Path(config.get('database', {}).get('path', '')) or config_path.with_suffix('.db')
    conn = db_connect(str(db_path))
    log.info(f'Database: {db_path}')

    # Separate API instances: substrate-interface is not thread-safe, and the
    # monitor loop runs in an executor thread while commands run in the async loop.
    cmd_api     = SubstrateInterface(url=endpoint)
    monitor_api = SubstrateInterface(url=endpoint)
    # Force metadata initialization so queries don't fail on first use
    cmd_api.get_chain_head()
    monitor_api.get_chain_head()
    log.info(f'Connected to node: {endpoint}')

    app = Application.builder().token(bot_token).build()
    app.bot_data['conn'] = conn
    app.bot_data['api']  = cmd_api

    app.add_handler(CommandHandler('start',      cmd_start))
    app.add_handler(CommandHandler('register',   cmd_register))
    app.add_handler(CommandHandler('unregister', cmd_unregister))
    app.add_handler(CommandHandler('wallet',     cmd_wallet))
    app.add_handler(CommandHandler('unwallet',   cmd_unwallet))
    app.add_handler(CommandHandler('status',     cmd_status))
    app.add_handler(CommandHandler('network',    cmd_network))
    app.add_handler(CommandHandler('auction',    cmd_auction))
    app.add_handler(MessageHandler(
        filters.REPLY & filters.TEXT & ~filters.COMMAND,
        handle_force_reply,
    ))
    app.add_handler(CallbackQueryHandler(callback_unregister,     pattern='^unreg:'))
    app.add_handler(CallbackQueryHandler(callback_unwallet,       pattern='^unwal:'))
    app.add_handler(CallbackQueryHandler(callback_ack_validator,  pattern='^ackv:'))
    app.add_handler(CallbackQueryHandler(callback_ack_aggregate,  pattern='^ackop:'))
    app.add_handler(CallbackQueryHandler(callback_ack_all,        pattern='^ackall$'))

    async def post_init(app):
        await app.bot.set_my_commands([
            BotCommand('status',     'Show current status of monitored operators'),
            BotCommand('network',    'Show global Chainflip network statistics'),
            BotCommand('auction',    'Show projected auction seats and bids by operator'),
            BotCommand('register',   'Monitor a Chainflip operator (provide address)'),
            BotCommand('unregister', 'Stop monitoring an operator'),
            BotCommand('wallet',     'Track a delegator wallet (0x… address, optional label)'),
            BotCommand('unwallet',   'Remove a tracked wallet'),
        ])
        app.bot_data['loop'] = asyncio.get_event_loop()
        app.bot_data['monitor_task'] = asyncio.create_task(
            monitor_loop(app, conn, monitor_api, poll_interval, reminder_interval)
        )

    async def post_shutdown(app):
        task = app.bot_data.get('monitor_task')
        if task:
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

    app.post_init = post_init
    app.post_shutdown = post_shutdown

    log.info('Bot started.')
    app.run_polling()

main()
