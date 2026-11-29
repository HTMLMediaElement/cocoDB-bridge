"""Independent rolling Claude and agy quota accounting and Owner admission."""

from dataclasses import dataclass
from datetime import datetime, timezone
import json
import math
import os
import re
import shlex
import sqlite3
import time
import urllib.parse

from bridge import gate, hapi, journal


CLAUDE_WINDOWS = ('five_hour', 'seven_day')
CLAUDE_STATUSLINE_SOURCE = 'claude-statusline'
_CLAUDE_SNAPSHOT_FUTURE_SKEW_SECONDS = 5.0
_CLAUDE_RECENT_RESET_SECONDS = 1800.0
_CLAUDE_REFRESH_EVENT_PREFIX = 'quota-refresh:claude:'


@dataclass(frozen=True)
class Config:
    window_seconds: float = 18000
    token_budget: float = 30_000_000
    main_reserve_pct: float = 35
    max_concurrent_opus_owners: int = 2
    per_owner_budget_pct: float = 30
    dispatch_only_threshold_pct: float = 70
    queue_threshold_pct: float = 85
    weekly_dispatch_only_threshold_pct: float = 70.0
    weekly_queue_threshold_pct: float = 85.0
    weekly_window_seconds: float = 604800.0
    signal_ttl_seconds: float = 1800.0

    @classmethod
    def from_env(cls):
        values = {}
        for name, field in cls.__dataclass_fields__.items():
            key = 'COCODB_CLAUDE_5H_TOKEN_BUDGET' if name == 'token_budget' else 'COCODB_CLAUDE_' + name.upper()
            value = os.environ.get(key)
            values[name] = type(field.default)(value) if value is not None else field.default
        config = cls(**values)
        if (not all(math.isfinite(getattr(config, key)) for key in values)
                or min(config.window_seconds, config.weekly_window_seconds, config.signal_ttl_seconds,
                       config.token_budget) <= 0 or config.max_concurrent_opus_owners < 1):
            raise ValueError('invalid_claude_quota_config')
        if any(not 0 <= getattr(config, key) <= 100 for key in (
                'main_reserve_pct', 'per_owner_budget_pct', 'dispatch_only_threshold_pct', 'queue_threshold_pct',
                'weekly_dispatch_only_threshold_pct', 'weekly_queue_threshold_pct')):
            raise ValueError('invalid_claude_quota_config')
        return config


# p10-agy-capacity-audit/REPORT.md §1.2: real banner samples 3,687,434.5
# and 13,303,379.6 undercount the account window. The accompanying ledger
# estimate puts 100% near 19M: 19M * 0.9 = 17.1M, rounded down to 17M.
AGY_TOKEN_BUDGET_FLOOR = 17_000_000
AGY_BUDGET_FLOOR_BASIS = 'p10-agy-capacity-audit/REPORT.md §1.2; ledger full-scale ~19M * 0.9, rounded down to 17M'


@dataclass(frozen=True)
class AgyConfig:
    window_seconds: float = 18000
    token_budget: float = AGY_TOKEN_BUDGET_FLOOR
    looper_reserve_pct: float = 35
    max_concurrent_neon_owners: int = 2
    per_owner_budget_pct: float = 30
    dispatch_only_threshold_pct: float = 70
    queue_threshold_pct: float = 85

    @classmethod
    def from_env(cls):
        values = {}
        for name, field in cls.__dataclass_fields__.items():
            key = 'COCODB_AGY_5H_TOKEN_BUDGET' if name == 'token_budget' else 'COCODB_AGY_' + name.upper()
            value = os.environ.get(key)
            values[name] = type(field.default)(value) if value is not None else field.default
        config = cls(**values)
        if (not all(math.isfinite(getattr(config, key)) for key in values)
                or config.window_seconds <= 0 or config.token_budget <= 0 or config.max_concurrent_neon_owners < 1
                or any(not 0 <= getattr(config, key) <= 100 for key in (
                    'looper_reserve_pct', 'per_owner_budget_pct', 'dispatch_only_threshold_pct', 'queue_threshold_pct'))):
            raise ValueError('invalid_agy_quota_config')
        return config


def timestamp(value, default=None):
    if value is None:
        return time.time() if default is None else default
    if isinstance(value, str):
        try:
            value = float(value)
        except ValueError:
            return datetime.fromisoformat(value.replace('Z', '+00:00')).timestamp()
    value = float(value)
    if not math.isfinite(value):
        raise ValueError('invalid_claude_quota_timestamp')
    return value / 1000 if value > 100_000_000_000 else value


def _objects(value):
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except ValueError:
            return
    if isinstance(value, dict):
        yield value
        for child in value.values():
            if isinstance(child, (dict, list, str)):
                yield from _objects(child)
    elif isinstance(value, list):
        for child in value:
            yield from _objects(child)


def _reset_at(value, observed, window_seconds, text=''):
    if value is not None:
        try:
            return timestamp(value)
        except (ValueError, TypeError, OverflowError):
            pass
    duration = re.search(r'resets?\s+in\s+((?:\d+(?:\.\d+)?\s*(?:hours?|hrs?|h|minutes?|mins?|m|seconds?|secs?|s)\s*)+)', text, re.I)
    if duration:
        intervals = re.findall(r'(\d+(?:\.\d+)?)\s*([hms])', duration[1], re.I)
        return observed + sum(float(count) * {'h': 3600, 'm': 60, 's': 1}[unit.lower()] for count, unit in intervals)
    return observed + window_seconds


def _record_pool_signal(path, pool, source, utilization_pct, reset_at, limited, recorded_at, note):
    config = AgyConfig.from_env() if pool == 'agy' else Config.from_env()
    observed = timestamp(recorded_at)
    pct = None if utilization_pct is None else float(utilization_pct)
    if pct is not None and not 0 <= pct <= 100:
        raise ValueError('invalid_' + pool + '_quota_signal')
    seconds = config.weekly_window_seconds if pool == 'claude' and note == 'seven_day' else config.window_seconds
    reset = (_reset_at(reset_at, observed, seconds, note) if limited else
             timestamp(reset_at) if reset_at is not None else None)
    conflict = 'source' if pool == 'agy' else 'source,recorded_at,note'
    preserve_limit = 'AND (limited=0 OR excluded.limited=1)' if pool == 'claude' else ''
    with journal.transaction(path) as conn:
        if pool == 'claude' and source.startswith('hapi-catalogue:'):
            previous = conn.execute('''SELECT limited,utilization_pct,reset_at FROM claude_quota_signals
                WHERE source=? AND note=? ORDER BY recorded_at DESC LIMIT 1''', (source, note)).fetchone()
            if (previous and previous['limited'] == bool(limited) and previous['utilization_pct'] == pct
                    and (previous['reset_at'] == reset or limited and reset_at is None)):
                # Catalogue activity time can advance while the provider sample stays the same.
                return
        if pool == 'agy' and not limited:
            previous = conn.execute('SELECT * FROM agy_quota_signals WHERE source=?', (source,)).fetchone()
            if (previous and previous['limited'] and previous['reset_at'] > observed
                    and previous['recorded_at'] > _recovered_at(conn, pool)):
                return  # An ordinary percentage sample cannot revoke provider exhaustion.
        conn.execute(f"""INSERT INTO {pool}_quota_signals VALUES (?,?,?,?,?,?)
            ON CONFLICT({conflict}) DO UPDATE SET utilization_pct=excluded.utilization_pct, reset_at=excluded.reset_at,
            limited=excluded.limited, recorded_at=excluded.recorded_at, note=excluded.note
            WHERE excluded.recorded_at>={pool}_quota_signals.recorded_at {preserve_limit}""",
            (source, pct, reset, int(bool(limited)), observed, note))
        if limited and note != 'seven_day':
            # Cooldown repeats preserve the episode's first hit and peak usage.
            if pool == 'agy':
                table, column = 'agy_usage_ledger', 'observed_at'
                weighted = 'input_tokens + output_tokens*5 + thinking_tokens*5 + cache_read_tokens*0.1'
            else:
                table, column, weighted = 'claude_usage_ledger', 'recorded_at', 'weighted_tokens'
            total = conn.execute(f'SELECT COALESCE(SUM({weighted}),0) FROM {table} WHERE {column}>? AND {column}<=?',
                                 (observed-config.window_seconds, observed)).fetchone()[0]
            floor = 0
            if pool == 'claude':
                floor = _no_banner_floor(conn, observed, config.window_seconds)
                reason = ('accounting_coverage_gap' if total < floor else
                          'safety_factor_floored' if .9 * total < floor else 'accepted')
                repeated = conn.execute('''SELECT 1 FROM claude_calibration_audit
                    WHERE source=? AND note=? AND no_banner_floor=? AND reason=?
                    AND (reason='accounting_coverage_gap' OR raw_weighted_tokens=?)
                    AND observed_at<=? AND ?<reset_at LIMIT 1''',
                    (source, note, floor, reason, total, observed, observed)).fetchone()
                inserted = repeated or conn.execute('''INSERT OR IGNORE INTO claude_calibration_audit
                    VALUES (?,?,?,?,?,?,?)''', (source, observed, note, reset, total, floor, reason)).rowcount
                # Raw evidence and its decision are immutable, including on re-sync.
                if not inserted or reason == 'accounting_coverage_gap':
                    return
                # A rejected first hit is still the start of the exhaustion
                # episode if later coverage becomes sufficient to calibrate it.
                first_hit = conn.execute('''SELECT source,observed_at,reset_at,note
                    FROM claude_calibration_audit WHERE reason='accounting_coverage_gap'
                    AND ((observed_at<=? AND ?<reset_at)
                        OR (?<observed_at AND observed_at<?)
                        OR (ABS(?-reset_at)<=60 AND ABS(?-observed_at)<=18000))
                    ORDER BY observed_at LIMIT 1''',
                    (observed, observed, observed, reset, reset, observed)).fetchone()
                if first_hit and first_hit['observed_at'] < observed:
                    source, observed, reset, note = (first_hit['source'], first_hit['observed_at'],
                                                    min(reset, first_hit['reset_at']), first_hit['note'])
            journal._record_calibration_sample(conn, pool, source, observed, reset, total, note,
                                               calibration_floor=floor)


def record_signal(path, source, utilization_pct=None, reset_at=None, limited=False,
                  recorded_at=None, note='five_hour'):
    _record_pool_signal(path, 'claude', source, utilization_pct, reset_at, limited, recorded_at, note)


def _read_claude_rate_limits(config, now):
    # Optional, deprecated statusline input for older installations; disabled by default.
    # Active only when COCODB_CLAUDE_RATE_LIMITS_FILE is explicitly exported (deploy no longer sets it).
    path = os.environ.get('COCODB_CLAUDE_RATE_LIMITS_FILE')
    if not path or not os.path.isfile(path):
        return []
    try:
        with open(path, encoding='utf-8') as stream:
            raw = stream.read(16_385)
        if len(raw) > 16_384:
            return []
        data = json.loads(raw)
        if not isinstance(data, dict) or type(data.get('updated_at')) not in (int, float, str):
            return []
        observed = timestamp(data['updated_at'])
    except (OSError, ValueError, OverflowError, RecursionError):
        return []
    # The host statusline clock can be slightly ahead of the sampling clock.
    if not now-config.signal_ttl_seconds < observed <= now + _CLAUDE_SNAPSHOT_FUTURE_SKEW_SECONDS:
        return []
    readings = []
    for window in CLAUDE_WINDOWS:
        reading = data.get(window)
        if not isinstance(reading, dict):
            continue
        used = reading.get('used_percentage', reading.get('utilization'))
        reset = reading.get('resets_at', reading.get('resetsAt'))
        if type(used) not in (int, float, str) or type(reset) not in (int, float, str):
            continue
        try:
            used, reset = float(used), timestamp(reset)
        except (ValueError, OverflowError):
            continue
        if 'used_percentage' not in reading and 0 < used <= 1:
            used *= 100
        if 0 <= used <= 100 and reset > now:
            readings.append((window, observed, used, reset))
    return readings


def _record_claude_rate_limits(conn, readings):
    for window, observed, used, reset in readings:
        # Keep the observation timestamp from the host and ignore replayed or older files.
        conn.execute('''INSERT OR IGNORE INTO claude_quota_signals (source,utilization_pct,reset_at,limited,recorded_at,note)
            SELECT ?,?,?,0,?,? WHERE NOT EXISTS (SELECT 1 FROM claude_quota_signals
                WHERE source=? AND note=? AND recorded_at>=?)''',
            (CLAUDE_STATUSLINE_SOURCE, used, reset, observed, window, CLAUDE_STATUSLINE_SOURCE, window, observed))


def sync_claude_rate_limits(path, now=None):
    """Refresh the optional statusline data without querying HAPI."""
    config, now = Config.from_env(), timestamp(now)
    readings = _read_claude_rate_limits(config, now)
    if readings:
        with journal.transaction(path) as conn:
            _record_claude_rate_limits(conn, readings)
            _publish_claude_refresh(conn, config, now, (window for window, *_ in readings),
                                    _claude_recovery_cutoffs(conn))


def _no_banner_floor(conn, now, window_seconds):
    return conn.execute('''SELECT COALESCE(MAX(weighted_tokens),0) FROM claude_no_banner_observations
        WHERE observed_at>? AND observed_at<=?''', (now-window_seconds, now)).fetchone()[0]


def _record_no_banner_observation(conn, source, observed_at, weighted_tokens, provenance,
                                  imported_at, operator=None):
    values = (weighted_tokens, provenance, json.dumps(operator, sort_keys=True) if operator else None)
    old = conn.execute('''SELECT weighted_tokens,provenance,operator_json FROM claude_no_banner_observations
        WHERE source=? AND observed_at=?''', (source, observed_at)).fetchone()
    if old is not None and tuple(old) != values:
        raise ValueError('no_banner_observation_conflict')
    conn.execute('INSERT OR IGNORE INTO claude_no_banner_observations VALUES (?,?,?,?,?,?)',
                 (source, observed_at, *values, imported_at))


def import_no_banner_observation(path, data, now=None):
    """Private operator attestation of a verified historical observation, never reconstruction."""
    from bridge.core_admin import require_operator
    operator = require_operator(path)
    now = time.time() if now is None else now
    if not isinstance(data, dict) or set(data) != {'source', 'observed_at', 'weighted_tokens', 'provenance'}:
        raise ValueError('invalid_no_banner_observation')
    if type(data['observed_at']) not in (int, float, str):
        raise ValueError('invalid_no_banner_observation')
    observed = timestamp(data['observed_at'])
    weighted = data['weighted_tokens']
    if (type(weighted) not in (int, float) or not math.isfinite(weighted) or not 0 < weighted <= 1e15
            or not now-Config.from_env().window_seconds < observed <= now
            or any(not isinstance(data[key], str) or not data[key].strip() or len(data[key]) > 2048
                   for key in ('source', 'provenance')) or data['source'] == 'service'):
        raise ValueError('invalid_no_banner_observation')
    with journal.connect(path, write=True):
        pass
    with journal.transaction(path) as conn:
        _record_no_banner_observation(conn, data['source'], observed, weighted, data['provenance'], now, operator)
    return dict(status='recorded', observed_at=observed, weighted_tokens=weighted, operator=operator)


def _budget(conn, pool, initial):
    rows = conn.execute("""SELECT window_weighted_tokens,calibration_floor FROM quota_calibration_samples
        WHERE pool=? AND window_weighted_tokens>0 ORDER BY observed_at DESC,id DESC LIMIT 3""", (pool,)).fetchall()
    count = conn.execute('SELECT COUNT(*) FROM quota_calibration_samples WHERE pool=?', (pool,)).fetchone()[0]
    calibrated = .9 * min(row[0] for row in rows) if rows else None
    if pool == 'claude' and rows:
        # The newest accepted episode establishes the floor for this calibration;
        # an older episode's expired evidence cannot constrain every later one.
        calibrated = max(calibrated, rows[0][1])
    elif pool == 'agy' and rows:
        # The configured baseline is also the floor; explicit overrides remain supported.
        calibrated = max(calibrated, initial)
    return dict(initial_token_budget=initial, calibrated_token_budget=calibrated,
                calibration_samples_count=count, token_budget=calibrated if rows else initial)


UPWARD_BUDGET_HEADROOM = 1.5


def _adjust_budget_upward(budget, limited, weighted_tokens, pool='agy'):
    calibrated = budget['calibrated_token_budget']
    if pool == 'claude':
        if not limited:
            budget['token_budget'] = max(budget['initial_token_budget'],
                                         calibrated * UPWARD_BUDGET_HEADROOM if calibrated is not None else 0)
        budget['budget_adjusted_upward'] = bool(not limited and calibrated is not None
                                              and budget['token_budget'] > calibrated)
        return budget['token_budget']
    budget['budget_adjusted_upward'] = bool(not limited and calibrated is not None
                                          and weighted_tokens > calibrated)
    if budget['budget_adjusted_upward']:
        budget['token_budget'] = min(weighted_tokens, calibrated * UPWARD_BUDGET_HEADROOM)
    return budget['token_budget']


def _validate_pool_window(pool, window):
    if pool not in ('agy', 'claude'):
        raise ValueError('invalid_quota_pool')
    if window not in ('five_hour', 'seven_day', 'all'):
        raise ValueError('invalid_quota_window')


def _recovered_at(conn, pool, window='five_hour', *, operator_only=False):
    """Read old journals without migrating them; automatic evidence only clears limits."""
    _validate_pool_window(pool, window)
    tables = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    cutoff = -1
    if 'quota_recoveries' in tables:
        cutoff = conn.execute("""SELECT COALESCE(MAX(confirmed_at),-1) FROM quota_recoveries
            WHERE pool=? AND window IN (?, 'all') AND (?=0 OR source='operator')""",
            (pool, window, int(operator_only))).fetchone()[0]
    if pool == 'agy' and window == 'five_hour' and 'agy_quota_recoveries' in tables:
        cutoff = max(cutoff, conn.execute(
            'SELECT COALESCE(MAX(confirmed_at),-1) FROM agy_quota_recoveries').fetchone()[0])
    return cutoff


def _claude_recovery_cutoffs(conn):
    """Load both windows' attested and operator cutoffs in one query."""
    try:
        rows = conn.execute("""WITH windows(name) AS (VALUES (?),(?))
            SELECT name, COALESCE(MAX(confirmed_at),-1),
                COALESCE(MAX(CASE WHEN source='operator' THEN confirmed_at END),-1)
            FROM windows LEFT JOIN quota_recoveries ON pool='claude' AND window IN (name,'all')
            GROUP BY name""", CLAUDE_WINDOWS)
        return {window: (attested, operator) for window, attested, operator in rows}
    except sqlite3.OperationalError as exc:
        if str(exc) != 'no such table: quota_recoveries':
            raise
        return dict.fromkeys(CLAUDE_WINDOWS, (-1, -1))


def _claude_queue_threshold(config, window):
    return config.weekly_queue_threshold_pct if window == 'seven_day' else config.queue_threshold_pct


def _claude_window_signals(conn, config, now, window, window_seconds=None, *, recent_resets=False,
                           recovery_cutoffs=None):
    weekly = int(window == 'seven_day')
    if recovery_cutoffs is None:
        recovery_cutoffs = _claude_recovery_cutoffs(conn)
    recovered, operator = recovery_cutoffs[window]
    utilization_ttl = min(config.signal_ttl_seconds, window_seconds or (
        config.weekly_window_seconds if weekly else config.window_seconds))
    # Attestation can consider recently reset limits. Active limits expire at the provider reset.
    reset_after = now-_CLAUDE_RECENT_RESET_SECONDS if recent_resets else now
    # Validated snapshots supersede older utilization evidence even after the
    # snapshot itself ages out. Hard limits need a later low reading or a reset.
    statusline_at = conn.execute('''SELECT COALESCE(MAX(recorded_at),-1) FROM claude_quota_signals
        WHERE source=? AND note=?''', (CLAUDE_STATUSLINE_SOURCE, window)).fetchone()[0]
    return [dict(row) for row in conn.execute('''SELECT s.* FROM claude_quota_signals s
        WHERE (s.note IS 'seven_day')=? AND (
            (s.limited=1 AND s.recorded_at>? AND s.reset_at>? AND NOT EXISTS (
                SELECT 1 FROM claude_quota_signals trusted
                WHERE trusted.source=? AND trusted.note=? AND trusted.recorded_at>s.recorded_at
                AND (trusted.utilization_pct<? OR trusted.reset_at>s.reset_at)))
            OR (s.limited=0 AND s.recorded_at>? AND (s.reset_at IS NULL OR s.reset_at>?)
                AND (s.source=? OR s.recorded_at>?) AND NOT EXISTS (
                    SELECT 1 FROM claude_quota_signals newer
                    WHERE newer.source=s.source AND newer.recorded_at>s.recorded_at
                    AND newer.limited=0 AND newer.utilization_pct IS NOT NULL
                    AND (newer.note IS 'seven_day')=?)))
        ORDER BY s.recorded_at''',
        (weekly, recovered, reset_after,
         CLAUDE_STATUSLINE_SOURCE, window, _claude_queue_threshold(config, window),
         max(operator, now-utilization_ttl), now, CLAUDE_STATUSLINE_SOURCE, statusline_at, weekly))]


def _active_signals(conn, pool, now, window_seconds=None, window='five_hour'):
    _validate_pool_window(pool, window)
    windows = CLAUDE_WINDOWS if window == 'all' else (window,)
    if pool == 'claude':
        config = Config.from_env()
        cutoffs = _claude_recovery_cutoffs(conn)
        return [row for name in windows
                for row in _claude_window_signals(conn, config, now, name, window_seconds, recovery_cutoffs=cutoffs)]
    config = AgyConfig.from_env()
    cutoffs = {name: (_recovered_at(conn, pool, name),
                      _recovered_at(conn, pool, name, operator_only=True)) for name in windows}
    rows = conn.execute(f"""SELECT * FROM {pool}_quota_signals
        WHERE reset_at IS NULL OR reset_at>? ORDER BY recorded_at""", (now,))
    return [dict(row) for row in rows
            if (name := ('seven_day' if row['note'] == 'seven_day' else 'five_hour')) in cutoffs
            and (row['recorded_at'] > now - (window_seconds or config.window_seconds)
                or (row['limited'] or name == 'seven_day') and row['reset_at'] is not None)
            and row['recorded_at'] > cutoffs[name][0 if row['limited'] else 1]]


def _hard_limit_until(signals, now):
    return max((row['reset_at'] for row in signals
                if row['limited'] and row['reset_at'] is not None and row['reset_at'] > now), default=None)


def exhausted_until(conn, pool, now=None, window='five_hour'):
    now = time.time() if now is None else now
    return _hard_limit_until(_active_signals(conn, pool, now, window=window), now)


def _write_recovery(conn, pool, window, source, confirmed_at, data, operator=None):
    request = json.dumps(data, sort_keys=True)
    old = conn.execute('SELECT * FROM quota_recoveries WHERE request_id=?', (data['request_id'],)).fetchone()
    if old and (old['pool'], old['window'], old['source'], old['request_json']) != (pool, window, source, request):
        raise ValueError('quota_recovery_conflict')
    if not old:
        signals = [dict(row) for row in conn.execute(f'SELECT * FROM {pool}_quota_signals')]
        conn.execute('INSERT INTO quota_recoveries VALUES (?,?,?,?,?,?,?,?)',
                     (data['request_id'], pool, window, source, confirmed_at, request,
                      json.dumps(operator, sort_keys=True) if operator else None,
                      json.dumps(signals, sort_keys=True)))
        # The request row deduplicates attested recoveries in this transaction.
        journal.owner_control_event(conn, 'pool', 'quota_recovered', pool=pool, reason=source)
    return old


def _claude_refresh_event_id(window, episode):
    return _CLAUDE_REFRESH_EVENT_PREFIX + json.dumps(
        (window, episode['source'], episode['recorded_at'], episode['note']), separators=(',', ':'))


def _publish_claude_refresh(conn, config, now, windows, recovery_cutoffs):
    # v21 reserves quota_recoveries for explicit attestations. Each refresh
    # closes the window's observed blocking episode in the durable event stream.
    refreshed = dict(conn.execute('''WITH refreshes(episode) AS (
        SELECT substr(event_id,?) FROM owner_control_events
        WHERE event_id GLOB ? AND kind='quota_recovered' AND reason IN ('signal_refresh','provider_reset')
    )
    SELECT json_extract(episode,'$[0]'), COALESCE(MAX(json_extract(episode,'$[2]')),-1)
    FROM refreshes WHERE json_valid(episode) GROUP BY 1''',
        (len(_CLAUDE_REFRESH_EVENT_PREFIX)+1, _CLAUDE_REFRESH_EVENT_PREFIX+'*')))
    for window in windows:
        threshold = _claude_queue_threshold(config, window)
        blocked = [row for row in _claude_window_signals(conn, config, now, window, recovery_cutoffs=recovery_cutoffs)
                   if row['limited'] or (row['utilization_pct'] is not None and row['utilization_pct'] >= threshold)]
        # A new statusline window may replace an old block and itself be above threshold.
        successor = blocked[0] if len(blocked) == 1 and blocked[0]['source'] == CLAUDE_STATUSLINE_SOURCE else None
        if blocked and successor is None:
            continue
        recovered, operator = recovery_cutoffs[window]
        closed_at = refreshed.get(window, -1)
        episode = conn.execute('''SELECT * FROM claude_quota_signals WHERE (note IS 'seven_day')=? AND
            ((limited=1 AND recorded_at>?) OR (limited=0 AND recorded_at>? AND utilization_pct>=?))
            AND (? IS NULL OR (recorded_at<? AND reset_at<?))
            ORDER BY recorded_at DESC, limited DESC, source, note LIMIT 1''',
            (int(window == 'seven_day'), max(recovered, closed_at), max(operator, closed_at), threshold,
             successor['reset_at'] if successor else None, successor['recorded_at'] if successor else None,
             successor['reset_at'] if successor else None)).fetchone()
        if episode is None:
            continue
        reset = episode['reset_at']
        reason = 'provider_reset' if successor or (reset is not None and reset <= now) else 'signal_refresh'
        journal.owner_control_event(conn, 'pool', 'quota_recovered', pool='claude', reason=reason,
                                    event_id=_claude_refresh_event_id(window, episode))


def _publish_agy_reset(conn, now):
    """Publish a refreshed availability edge once per observed quota episode."""
    if exhausted_until(conn, 'agy', now, window='all') is not None:
        return
    seconds = AgyConfig.from_env().window_seconds
    recovered_at = _recovered_at(conn, 'agy')
    reset = conn.execute("""SELECT MAX(COALESCE(reset_at,recorded_at+?))
        FROM agy_quota_signals WHERE note IS NOT 'seven_day' AND recorded_at>?
        AND limited=1 AND COALESCE(reset_at,recorded_at+?)<=?""",
        (seconds, recovered_at, seconds, now)).fetchone()[0]
    if reset is not None:
        episodes = [('five_hour', reset, recovered_at)]
        event_id = 'quota-reset:agy:' + json.dumps(episodes, separators=(',', ':'))
        journal.owner_control_event(conn, 'pool', 'quota_recovered', pool='agy', reason='provider_reset',
                                    event_id=event_id)


def _evaluate_pool(path, pool, now):
    evaluate = evaluate_agy_quota if pool == 'agy' else evaluate_quota
    return evaluate(path, now=now, update_modes=False)


def recover_quota(path, pool, data, window='all', now=None):
    """Private operator confirmation, never inferred from a zero utilization sample."""
    from bridge.core_admin import require_operator
    operator = require_operator(path)
    _validate_pool_window(pool, window)
    now = timestamp(now)
    if (not isinstance(data, dict) or set(data) != {'request_id', 'provenance'} or
            any(not isinstance(data[key], str) or not data[key].strip() or len(data[key]) > 2048
                for key in ('request_id', 'provenance'))):
        raise ValueError('invalid_quota_recovery')
    with journal.transaction(path) as conn:
        old = _write_recovery(conn, pool, window, 'operator', now, data, operator)
        confirmed = old['confirmed_at'] if old else now
    return dict(status='duplicate' if old else 'recovered', pool=pool, window=window,
                request_id=data['request_id'], confirmed_at=confirmed,
                quota=_evaluate_pool(path, pool, now))


def recover_agy(path, data, now=None):
    """Compatibility alias for the original agy operator API."""
    return recover_quota(path, 'agy', data, now=now)


def _probe_error(exc, call_site):
    code = 'probe_timeout' if isinstance(exc, TimeoutError) else hapi.error_code(exc)
    # Persist only fixed call-site labels and typed status, never an HTTP
    # body, URL, bearer token, or arbitrary exception text.
    if isinstance(exc, hapi.HapiError) and exc.http_status is not None:
        detail = f'{code}:{exc.http_status}:{call_site}'
        if exc.request_path == '/api/auth':
            detail += ':authenticate'
    else:
        # Keep the existing non-HTTP codes stable. Readiness is a new stage.
        detail = f'{code}:get_session' if call_site == 'get_session' else code
    return code, detail


def _probe_interval():
    try:
        return float(os.environ.get('COCODB_QUOTA_PROBE_INTERVAL_SECONDS', '1800'))
    except ValueError:
        return float('nan')


def _probe_cooling_down(conn, pool, now, interval):
    if not math.isfinite(interval) or interval < 0:
        return True  # Invalid configuration is not a probe attempt.
    state = conn.execute('SELECT * FROM quota_probe_state WHERE pool=?', (pool,)).fetchone()
    if not state:
        return False
    return now - state['last_probe_at'] < interval


def probe_due(conn, pool, now=None):
    return not _probe_cooling_down(conn, pool, timestamp(now), _probe_interval())


def probe_exhausted_pool(path, pool, client, *, machine_id=None, directory=None, model=None,
                         now=None, force=False, poll_interval=1.0, timeout_seconds=None,
                         sleep_fn=time.sleep):
    """Confirm recovery using a disposable HAPI session, outside Owner lifecycle state."""
    _validate_pool_window(pool, 'all')
    now = timestamp(now)
    probe_at = now
    snapshot = _evaluate_pool(path, pool, now)
    with journal.connect(path) as conn:
        exhausted = exhausted_until(conn, pool, now, window='all') is not None
        if not exhausted and not (pool == 'agy' and snapshot['probe_failed']):
            return dict(status='not_exhausted', pool=pool, quota=snapshot)
        interval = _probe_interval()
        if not math.isfinite(interval) or interval < 0:
            # Reject even a forced probe without consuming the previous cooldown.
            return dict(status='probe_failed', pool=pool, session_id=None, error_code='operation_failed',
                        error_detail='invalid_probe_config', quota=snapshot)
        if not force and _probe_cooling_down(conn, pool, now, interval):
            return dict(status='cooldown', pool=pool, quota=snapshot)
    machine_id = (machine_id or os.environ.get('COCODB_QUOTA_PROBE_MACHINE_ID')
                  or os.environ.get('COCODB_SA_HAPI_MACHINE_ID'))
    directory = (directory or os.environ.get('COCODB_QUOTA_PROBE_DIR')
                 or os.environ.get('COCODB_SA_OWNER_DIRECTORY'))
    if not machine_id or not directory:
        return dict(status='skipped_unconfigured', pool=pool, quota=snapshot)
    sid, status, error, error_detail = None, 'probe_failed', None, None
    call_site = None
    try:
        timeout = float(timeout_seconds if timeout_seconds is not None else
                        os.environ.get('COCODB_QUOTA_PROBE_TIMEOUT_SECONDS', '60'))
        if (not math.isfinite(timeout) or timeout <= 0 or not math.isfinite(poll_interval)
                or poll_interval <= 0):
            raise ValueError('invalid_probe_config')
        model = model or os.environ.get('COCODB_' + pool.upper() + '_PROBE_MODEL') or (
            'gemini-4-neon-high' if pool == 'agy' else 'haiku')
        permission = 'always-proceed' if pool == 'agy' else 'bypassPermissions'
        body = hapi.spawn_body(directory, pool, model, permission, effort='low')
        deadline = time.monotonic() + timeout
        polls = max(1, math.ceil(timeout / poll_interval))
        call_site = 'spawn'
        result, _ = client.post_with_raw('/api/machines/' + urllib.parse.quote(machine_id, safe='') + '/spawn', body)
        if isinstance(result, dict):
            sid = result.get('sessionId')
        if not sid or result.get('type') != 'success':
            raise ValueError('probe_spawn_invalid')
        endpoint = hapi.session_path(sid)
        # v0.34.5 spawn success acknowledges the runner webhook, not the
        # realtime session-alive event. The message route rejects inactive
        # sessions with 409. Wait for the observable precondition before the
        # first POST; do not retry a failed POST or change its localId.
        call_site = 'get_session'
        for _ in range(polls):
            if time.monotonic() >= deadline:
                raise TimeoutError()
            details = client.get(endpoint)
            session = details.get('session') if isinstance(details, dict) else None
            if not isinstance(session, dict) or type(session.get('active')) is not bool:
                raise ValueError('probe_session_invalid')
            if session['active']:
                break
            sleep_fn(min(poll_interval, max(0, deadline-time.monotonic())))
        else:
            raise TimeoutError()
        call_site = 'post_message'
        ack = client.post(endpoint + '/messages',
                          dict(text='Reply OK', localId=f'quota-probe:{pool}:{sid}'))
        if not isinstance(ack, dict) or ack.get('ok') is not True:
            raise ValueError('probe_delivery_failed')
        # Iteration bound also keeps deterministic tests with a no-op sleep finite.
        call_site = 'get_messages'
        for _ in range(polls):
            if time.monotonic() >= deadline:
                break
            result = client.get(endpoint + '/messages')
            messages = result.get('messages') if isinstance(result, dict) else None
            if not isinstance(messages, list) or any(not isinstance(row, dict) for row in messages):
                raise ValueError('probe_messages_invalid')
            events = []
            signal = _agy_signals if pool == 'agy' else _signals
            for row in messages:
                if _is_user_message(row):
                    continue
                at = timestamp(row.get('createdAt', row.get('timestamp')), now)
                if at <= now and _message_limited(pool, row):
                    continue  # Historical or undated limits are not this probe's response.
                events.append(row)
                signal(path, 'hapi:' + sid, row, at)
            if any(_message_limited(pool, row) for row in events):
                status = 'still_exhausted'
                break
            if any(_message_failed(pool, row) for row in events):
                raise ValueError('probe_response_error')
            replies = [row for row in events if _assistant_reply(pool, row)]
            if replies:
                if pool == 'claude':
                    # A reply can arrive after another worker records a limit during the probe.
                    reply_times = (timestamp(row.get('createdAt', row.get('timestamp')), now) for row in replies)
                    probe_at = max((at for at in reply_times if now < at <= now+timeout+60), default=now)
                with journal.transaction(path) as conn:
                    recovered = False
                    windows = CLAUDE_WINDOWS if pool == 'claude' else ('all',)
                    if pool == 'claude':
                        config = Config.from_env()
                        cutoffs = _claude_recovery_cutoffs(conn)
                    for win in windows:
                        if pool == 'claude':
                            signals = _claude_window_signals(
                                conn, config, probe_at, win, recent_resets=True, recovery_cutoffs=cutoffs)
                            latest_hit = max((row['recorded_at'] for row in signals if row['limited']), default=None)
                            if latest_hit is None or latest_hit >= probe_at:
                                continue
                        request_id = f'hapi_probe:claude:{win}:{sid}' if pool == 'claude' else f'hapi_probe:{pool}:{sid}'
                        _write_recovery(conn, pool, win, 'hapi_probe', probe_at,
                                        dict(request_id=request_id, session_id=sid))
                        recovered = True
                status = 'recovered' if recovered else 'still_exhausted'
                break
            sleep_fn(min(poll_interval, max(0, deadline-time.monotonic())))
        else:
            raise TimeoutError()
        if status == 'probe_failed':
            raise TimeoutError()
    except Exception as exc:
        error, error_detail = _probe_error(exc, call_site)
    finally:
        if sid:
            try:
                # HAPI archive stops the runner child; abort only interrupts a turn.
                archived = client.post(hapi.session_path(sid) + '/archive', {})
                if not isinstance(archived, dict) or archived.get('ok') is not True:
                    raise ValueError('probe_archive_invalid')
            except Exception as exc:
                _, detail = _probe_error(exc, 'archive')
                if not isinstance(exc, hapi.HapiError) or exc.http_status is None:
                    detail = 'probe_stop_failed'
                error_detail = f'{error_detail};{detail}' if error_detail else detail
                error = error or 'probe_stop_failed'
        with journal.transaction(path) as conn:
            conn.execute('INSERT OR REPLACE INTO quota_probe_state VALUES (?,?,?,?,?)',
                         (pool, now, status, sid, error_detail))
    return dict(status=status, pool=pool, session_id=sid, error_code=error, error_detail=error_detail,
                quota=_evaluate_pool(path, pool, probe_at))


def _message_limited(pool, message):
    if _is_user_message(message):
        return False
    for obj in _objects(message):
        if (obj.get('limited') or obj.get('isLimited')
                or pool == 'claude' and (obj.get('blocked') or obj.get('status') in ('blocked', 'reached'))
                or obj.get('status') in (429, '429', 'rejected', 'limited', 'exceeded', 'quota_exceeded', 'rate_limit_exceeded')
                or obj.get('code') in (429, '429', 'TooManyRequests', 'RESOURCE_EXHAUSTED')):
            return True
        text = obj.get('text', obj.get('message', obj.get('error', '')))
        if not isinstance(text, str):
            continue
        if pool == 'agy':
            scan = obj.get('type') not in _AGY_PROSE_TYPES or _AGY_BANNER_RE.match(text.strip())
            if scan and _AGY_LIMIT_TEXT_RE.search(text):
                return True
        elif (re.search(r'^(?:API Error:\s*|HTTP\s+|Error:\s*)?429\b', text.strip(), re.I)
              or _CLAUDE_LIMIT_TEXT_RE.search(text) and
              (_CLAUDE_BANNER_RE.match(text.strip()) or obj.get('type') in ('error', 'event', 'system', 'rate_limit_event')
               or obj.get('is_error') or 'error' in obj)
              or re.match(r'Claude AI usage limit reached\|', text.strip())):
            return True
    return False


_LEGACY_HOOK_BLOCK_PREFIXES = (
    '受管 Owner', '副 Owner 无权执行当前操作', 'Owner 输入格式错误', 'Owner 身份已绑定',
    '任务已 park', '托管会话状态不可读取', 'Owner hook 不可用', 'Owner quota state unavailable',
    'cocodb-core bridge daemon unavailable', 'cocodb-core bridge daemon rejected gate request',
    'circuit breaker', 'stale owner epoch', 'dispatch_only：', 'Owner invocation blocked',
)


def _hook_block_text(value):
    if isinstance(value, list):
        return any(_hook_block_text(child) for child in value)
    if not isinstance(value, str):
        return False
    text = value.lstrip('⚠\ufe0f \t\r\n')
    if text.startswith(gate.HOOK_BLOCK_MARKER):
        return True
    # Only historical, unmarked hook reasons need prose matching.
    if text.startswith(_LEGACY_HOOK_BLOCK_PREFIXES):
        return True
    if text.startswith(('[', '"')):
        try:
            return _hook_block_text(json.loads(text))
        except ValueError:
            pass
    return False


_NON_RESPONSE_TYPES = {'tool_use', 'tool_result', 'tool-call', 'tool-call-result', 'thinking', 'reasoning'}


def _failure_objects(value, *, root=True):
    """Inspect message envelopes, not quoted text or tool output."""
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except ValueError:
            return
    if isinstance(value, list):
        for child in value:
            if isinstance(child, (dict, list)):
                yield from _failure_objects(child, root=root)
    elif isinstance(value, dict) and value.get('type') not in _NON_RESPONSE_TYPES:
        yield value
        wire = (value.get('type') in ('output', 'codex', 'event', 'error', 'system')
                or value.get('type') is None and (root or value.get('role') != 'assistant'))
        for key in ('content', 'data', 'message', 'injectSteps', 'hookSpecificOutput'):
            child = value.get(key)
            if isinstance(child, (dict, list)) or wire and key in ('content', 'data') and isinstance(child, str):
                yield from _failure_objects(child, root=False)


def _hook_block_object(obj):
    if any(_hook_block_text(obj.get(key)) for key in ('reason', 'permissionDecisionReason', 'error')):
        return True
    error_message, error = obj.get('errorMessage'), obj.get('error')
    if isinstance(error_message, dict) and _hook_block_text(error_message.get('userMessage')):
        return True
    if isinstance(error, dict) and any(_hook_block_text(error.get(key)) for key in ('message', 'text', 'userMessage', 'reason')):
        return True
    if obj.get('type') in ('error', 'system', 'event') or obj.get('role') == 'system' or obj.get('is_error'):
        return any(_hook_block_text(obj.get(key)) for key in ('text', 'message', 'content', 'data'))
    return False


def _message_failed(pool, message):
    if _is_user_message(message):
        return False
    if _message_limited(pool, message):
        return True
    for obj in _failure_objects(message):
        if _hook_block_object(obj):
            return True
        if (obj.get('is_error') or obj.get('error') or obj.get('type') == 'error'
                or any(isinstance(obj.get(key), int) and obj[key] >= 400 for key in ('status', 'code'))):
            return True
        text = obj.get('text', obj.get('message', ''))
        if isinstance(text, str) and re.match(
                r'^(?:API Error:|Error:|Authentication (?:error|failed)\b|Unauthorized\b|Forbidden\b)', text.strip(), re.I):
            return True
    return False


def _assistant_reply(pool, message):
    if _is_user_message(message) or _message_failed(pool, message):
        return False
    ignored = _NON_RESPONSE_TYPES | {'result'}

    def walk(value, agent=False, reply=False):
        if isinstance(value, str):
            try:
                return walk(json.loads(value), agent, reply)
            except ValueError:
                return reply and bool(value.strip())
        if isinstance(value, list):
            return any(walk(child, agent, reply) for child in value)
        if not isinstance(value, dict) or value.get('type') in ignored:
            return False
        agent = agent or value.get('role') in ('agent', 'assistant') or value.get('type') == 'assistant'
        reply = reply or value.get('role') == 'assistant' or value.get('type') == 'assistant' or (
            pool == 'agy' and agent and value.get('type') == 'message')
        # Only message content carries replies; tool arguments and metadata do not.
        return any(walk(value[key], agent, reply) for key in ('text', 'message', 'content', 'data') if key in value)

    return walk(message)


def _recover_hapi_success(conn, pool, signal_events, complete_sessions, now, host_sessions=(),
                          *, claude_config=None, claude_cutoffs=None):
    limits_by_window = {}
    if pool == 'claude':
        config = claude_config or Config.from_env()
        if claude_cutoffs is None:
            claude_cutoffs = _claude_recovery_cutoffs(conn)
        for window in CLAUDE_WINDOWS:
            limits = [row for row in _claude_window_signals(
                conn, config, now, window, recent_resets=True, recovery_cutoffs=claude_cutoffs) if row['limited']]
            if limits:
                latest_hit = max(row['recorded_at'] for row in limits)
                reset = max(row['reset_at'] for row in limits)
                limits_by_window[window] = (latest_hit, reset if reset <= now else -1)
    else:
        limits = [row for row in _active_signals(conn, pool, now, window='all') if row['limited']]
        if limits:
            limits_by_window['all'] = (max(row['recorded_at'] for row in limits), -1)
    if not limits_by_window:
        return False
    managed = {row[0] for row in conn.execute('''
        SELECT hapi_session_id FROM owner_instances
            WHERE hapi_session_id IS NOT NULL AND runtime=?
        UNION SELECT hapi_session_id FROM operations WHERE hapi_session_id IS NOT NULL
        UNION SELECT last_session_id FROM quota_probe_state
            WHERE pool=? AND last_session_id IS NOT NULL''', (pool, pool))}
    latest = min(hit for hit, _ in limits_by_window.values())
    failures = {}
    replies = []
    observed_messages = set()
    for _, source, message, observed in signal_events:
        sid = source.removeprefix('hapi:')
        identity = message.get('uuid', message.get('id'))
        if _message_failed(pool, message):
            # A local refusal is not a provider failure and cannot invalidate
            # a separate real reply. Exclude its own identity even with usage.
            if not any(_hook_block_object(obj) for obj in _failure_objects(message)):
                failures[sid] = max(failures.get(sid, -1), observed)
            continue
        if not identity or message.get('createdAt', message.get('timestamp')) is None:
            continue
        if sid in managed or (sid in host_sessions and _assistant_reply(pool, message)):
            observed_messages.add((sid, str(identity)))
        if pool == 'agy' and _assistant_reply(pool, message):
            replies.append((sid, str(identity), observed))
    if pool == 'agy':
        rows = conn.execute('''SELECT session_id,msg_uuid,observed_at FROM agy_usage_ledger
            WHERE observed_at>? AND observed_at<=? AND (output_tokens>0 OR thinking_tokens>0)''', (latest, now+60))
    else:
        rows = conn.execute('''SELECT hapi_session_id,message_id,recorded_at FROM claude_usage_ledger
            WHERE recorded_at>? AND recorded_at<=? AND output_tokens>0''', (latest, now+60))
    candidates = [(sid, mid, at) for sid, mid, at in list(rows) + replies
                  if sid in complete_sessions and (sid, mid) in observed_messages
                  and latest < at <= now+60 and failures.get(sid, -1) < at]
    recovered = False
    for win, (latest_hit, reset) in limits_by_window.items():
        candidate = min((row for row in candidates if row[2] > latest_hit and row[2] >= reset),
                        key=lambda row: (row[2], row[0], row[1]), default=None)
        if candidate is None:
            continue
        sid, mid, at = candidate
        request_id = (f'hapi_success:claude:{win}:{sid}:{mid}' if pool == 'claude'
                      else f'hapi_success:{pool}:{sid}:{mid}')
        data = dict(request_id=request_id, session_id=sid, msg_id=mid)
        old = _write_recovery(conn, pool, win, 'hapi_success', at, data)
        if pool == 'claude':
            # Reuse the transaction's cutoffs when publishing subsequent refreshes.
            attested, operator = claude_cutoffs[win]
            claude_cutoffs[win] = (max(attested, old['confirmed_at'] if old else at), operator)
        recovered = True
    return recovered


def agy_long_exhausted(conn, now=None):
    """Only a real, unexpired provider limit with >1h left permits takeover."""
    now = time.time() if now is None else now
    until = exhausted_until(conn, 'agy', now)
    return until is not None and until - now > 3600


def _claude_signal_objects(value, window=None):
    """Keep the provider's window on nested objects, including JSON strings."""
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except ValueError:
            return
    if isinstance(value, dict):
        label = next((value[key] for key in ('rateLimitType', 'rate_limit_type', 'window', 'type')
                      if value.get(key) in ('five_hour', 'seven_day')), None)
        nested = [key for key in ('five_hour', 'seven_day') if isinstance(value.get(key), dict)]
        window = label or window
        # A nested window can label this envelope, but not its unknown siblings.
        yield value, label or (nested[0] if len(nested) == 1 else window)
        for key, child in value.items():
            if isinstance(child, (dict, list, str)):
                yield from _claude_signal_objects(child, key if key in ('five_hour', 'seven_day') else window)
    elif isinstance(value, list):
        for child in value:
            yield from _claude_signal_objects(child, window)


def _signals(path, source, value, observed):
    saw_banner = False
    for obj, window in _claude_signal_objects(value):
        text = obj.get('text', obj.get('message', obj.get('error', '')))
        # Weekly text has its own parser; it never passes through the 5h parser.
        weekly = re.match(r'(?:⚠\ufe0f?\s*)?Claude AI usage limit (warning|reached)\|(\d+)(?:\|(\d+))?\|seven_day(?:$|\s)',
                          text.strip()) if isinstance(text, str) else None
        if weekly:
            record_signal(path, source, int(weekly[3]) if weekly[3] else None,
                          float(weekly[2]), weekly[1] == 'reached', observed, 'seven_day')
            saw_banner = True  # Weekly evidence cannot attest to a 5h no-banner floor.
            continue
        if obj.get('status') in (429, '429') or obj.get('code') in (429, '429', 'TooManyRequests', 'RESOURCE_EXHAUSTED'):
            record_signal(path, source, limited=True, recorded_at=observed, note=window or 'five_hour')
            saw_banner = True
        if isinstance(text, str) and window != 'seven_day':
            if re.search(r'^(?:API Error:\s*|HTTP\s+|Error:\s*)?429\b', text.strip(), re.I):
                record_signal(path, source, limited=True, recorded_at=observed, note=text)
                saw_banner = True
            banner = _CLAUDE_LIMIT_TEXT_RE.search(text)
            if banner and (_CLAUDE_BANNER_RE.match(text.strip()) or
                           obj.get('type') in ('event', 'error', 'rate_limit_event', 'system') or
                           obj.get('is_error') or 'error' in obj):
                record_signal(path, source, limited=True, recorded_at=observed, note=text)
                saw_banner = True
            match = re.match(r'Claude AI usage limit (warning|reached)\|(\d+)(?:\|(\d+))?\|five_hour(?:$|\s)', text.strip())
            if match:
                record_signal(path, source, int(match[3]) if match[3] else None,
                              float(match[2]), match[1] == 'reached', observed, 'five_hour')
                saw_banner |= match[1] == 'reached'
        label = window or str(obj.get('rateLimitType', obj.get('rate_limit_type', obj.get('window', obj.get('type', '')))))
        if label not in ('five_hour', 'seven_day'):
            if not label and (obj.get('limited') or obj.get('isLimited')
                              or obj.get('status') in ('rejected', 'limited', 'exceeded')):
                label = 'five_hour'
            else:
                continue
        signal = obj
        if not any(key in signal for key in ('utilization_pct', 'utilization', 'utilizationPct',
                                              'limited', 'isLimited', 'blocked', 'status', 'code')):
            continue
        pct = signal.get('utilization_pct', signal.get('utilizationPct', signal.get('utilization')))
        if pct is not None and 'utilization_pct' not in signal and 'utilizationPct' not in signal:
            if label == 'seven_day':
                # Exactly 1 is ambiguous (1% or a full ratio); trust only strict fractions.
                numeric_pct = float(pct)
                if numeric_pct == 1:
                    pct = None
                elif 0 < numeric_pct < 1:
                    pct = numeric_pct * 100
            elif float(pct) <= 1:
                pct = float(pct) * 100
        status = signal.get('status', '')
        limited = signal.get('limited', signal.get('isLimited', bool(signal.get('blocked')) or
                             status in ('rejected', 'limited', 'exceeded', 'reached', 'blocked', 429, '429') or
                             signal.get('code') in (429, '429', 'TooManyRequests', 'RESOURCE_EXHAUSTED')))
        record_signal(path, source, pct, signal.get('reset_at', signal.get('resetsAt', signal.get('resetAt'))),
                      limited, observed, label)
        saw_banner |= bool(limited) or label == 'seven_day'
    return saw_banner


def record_messages(path, session_id, task_ref, messages, model='claude', signal_events=None, strict=False):
    found = False
    # Queue banners before parsing usage: malformed accounting on this page
    # must not hide a genuine provider block from the batch's signal pass.
    if signal_events is not None:
        for message in messages:
            observed_at = message.get('createdAt', message.get('timestamp'))
            if observed_at is not None and not _is_user_message(message):
                signal_events.append((path, 'hapi:' + session_id, message,
                                      timestamp(observed_at)))
    for message in messages:
        if _is_user_message(message):
            continue
        identity = message.get('uuid', message.get('id'))
        observed = timestamp(message.get('createdAt', message.get('timestamp')))
        candidates = list(_objects(message.get('content', message)))
        # Assistant usage is per response; result usage is cumulative for a query
        # and must never be added to those same responses.
        for obj in candidates:
            usage = obj.get('usage', obj.get('claude_usage'))
            if strict and usage is not None and not isinstance(usage, dict):
                raise ValueError('session_usage_invalid')
            if not isinstance(usage, dict) or obj.get('type') == 'result':
                continue
            if not any(key in usage for key in ('input_tokens', 'output_tokens', 'inputTokens', 'outputTokens')):
                continue
            if not identity:
                if strict:
                    raise ValueError('session_usage_identity_missing')
                continue
            values = [usage.get(key, usage.get(alias, 0)) for key, alias in (
                ('input_tokens', 'inputTokens'), ('output_tokens', 'outputTokens'),
                ('cache_read_input_tokens', 'cache_read_tokens'),
                ('cache_creation_input_tokens', 'cache_creation_tokens'))]
            if any(type(value) is not int or value < 0 for value in values):
                if strict:
                    raise ValueError('session_usage_invalid')
                continue
            # Configured window budgets use an input-equivalent token estimate.
            weighted = values[0] + 5 * values[1] + .1 * values[2] + 1.25 * values[3]
            with journal.transaction(path) as conn:
                conn.execute('INSERT OR IGNORE INTO claude_usage_ledger VALUES (?,?,?,?,?,?,?,?,?,?,?)',
                    (session_id, str(identity), task_ref, 'managed_owner' if task_ref else 'unmanaged_claude',
                     obj.get('model') or model or 'claude', *values, weighted, observed))
            found = True
            break
    if signal_events is not None:
        return found
    for message in messages:
        observed_at = message.get('createdAt', message.get('timestamp'))
        if observed_at is not None and not _is_user_message(message):
            _signals(path, 'hapi:' + session_id, message, timestamp(observed_at))
    return found


def _message_pages(client, session_id, cutoff):
    endpoint = hapi.session_path(session_id) + '/messages'
    seen = set()
    while True:
        result = client.get(endpoint)
        if not isinstance(result, dict):
            raise ValueError('session_messages_unavailable')
        messages = result.get('messages')
        if not isinstance(messages, list) or any(not isinstance(row, dict) for row in messages):
            raise ValueError('session_messages_unavailable')
        yield messages
        if 'page' in result and result['page'] is not None and not isinstance(result['page'], dict):
            raise ValueError('session_messages_page_invalid')
        if 'page' not in result and len(messages) >= 200:
            raise ValueError('session_messages_pagination_missing')
        page = result.get('page') or {}
        if not page.get('hasMore'):
            return
        if messages and all(timestamp(row.get('createdAt')) < cutoff for row in messages):
            return
        cursor = (page.get('nextBeforeAt'), page.get('nextBeforeSeq'))
        if None in cursor or cursor in seen:
            raise ValueError('session_messages_cursor_invalid')
        seen.add(cursor)
        endpoint = hapi.session_path(session_id) + '/messages?limit=200&beforeAt=' + str(cursor[0]) + '&beforeSeq=' + str(cursor[1])


def sync_claude_usage(path, client, now=None):
    """Sample the full HAPI catalogue, including ordinary unbound Claude sessions."""
    now = time.time() if now is None else now
    missing, error = 0, None
    signal_events = []
    complete_sessions = set()
    host_sessions = set()
    known_machines = {os.environ.get('COCODB_SA_HAPI_MACHINE_ID'),
                      os.environ.get('COCODB_QUOTA_PROBE_MACHINE_ID')} - {None, ''}
    gaps = []
    observation_complete = True
    config = Config.from_env()
    try:
        result = client.get('/api/sessions')
        sessions = result.get('sessions', []) if isinstance(result, dict) else result
        if not isinstance(sessions, list) or isinstance(result, dict) and 'sessions' not in result:
            raise ValueError('session_catalogue_unavailable')
        with journal.connect(path) as conn:
            managed = {row['hapi_session_id']: row['task_ref'] for row in conn.execute(
                "SELECT hapi_session_id,task_ref FROM owner_instances WHERE runtime='claude'")}
        for session in sessions:
            if not isinstance(session, dict) or not isinstance(session.get('metadata') or {}, dict):
                raise ValueError('session_catalogue_invalid')
            meta = session.get('metadata') or {}
            model = str(session.get('model') or meta.get('model') or '')
            flavor = session.get('flavor', meta.get('flavor'))
            if flavor != 'claude' and not (not flavor and not model or any(name in model.lower() for name in ('claude', 'opus', 'sonnet', 'haiku'))):
                continue
            if flavor and flavor != 'claude':
                continue
            sid = session.get('id', session.get('sessionId'))
            if not sid:
                missing += 1
                gaps.append('catalogue:session_id_missing')
                continue
            machine = meta.get('machineId')
            if flavor == 'claude' and isinstance(machine, str) and machine in known_machines:
                host_sessions.add(sid)
            if sid in managed and type(session.get('active')) is bool:
                _record_owner_activity(path, 'claude', sid, session['active'], now)
            updated = session.get('updatedAt')
            if session.get('active') is False and updated is not None and timestamp(updated) < now - Config.from_env().window_seconds:
                continue
            catalogue_at = updated if updated is not None else session.get('createdAt')
            if catalogue_at is not None:
                signal_events.append((path, 'hapi-catalogue:' + sid, {k: v for k, v in session.items() if k != 'messages'},
                                      timestamp(catalogue_at)))
            try:
                found = False
                message_count = 0
                for messages in _message_pages(client, sid, now - config.window_seconds):
                    message_count += len(messages)
                    found = record_messages(path, sid, managed.get(sid), messages, model,
                                            signal_events=signal_events, strict=True) or found
                with journal.connect(path) as conn:
                    ledger_ever = conn.execute('SELECT 1 FROM claude_usage_ledger WHERE hapi_session_id=? LIMIT 1', (sid,)).fetchone() is not None
                stale_placeholder = (message_count == 0 and not ledger_ever and updated is not None
                                     and timestamp(updated) < now - 86400)
                complete_sessions.add(sid)
                # No usage in an ordinary session means the token estimate lacks coverage.
                if not found and sid not in managed and not stale_placeholder:
                    missing += 1
                    gaps.append(sid + ':usage_missing')
                if not found and not stale_placeholder:
                    observation_complete = False
            except (hapi.HapiError, ValueError, KeyError, TypeError) as exc:
                missing += 1
                gaps.append(sid + ':' + type(exc).__name__ + ':' + str(exc)[:160])
    except (hapi.HapiError, ValueError, KeyError, IndexError, TypeError) as exc:
        missing, error = 1, type(exc).__name__
    # Usage from every session/page must be available before freezing limit samples.
    batch_banner = False
    signals_checked = not error and all(gap.endswith(':usage_missing') for gap in gaps)
    for event in sorted(signal_events, key=lambda event: event[3]):
        try:
            batch_banner = _signals(*event) or batch_banner
        except (ValueError, KeyError, TypeError):
            missing += 1
            signals_checked = False
            complete_sessions.clear()  # An unparsed signal may contain a newer pool limit.
    error = error or (';'.join(gaps) if gaps else None)
    readings = _read_claude_rate_limits(config, now)
    with journal.transaction(path) as conn:
        _record_claude_rate_limits(conn, readings)
        cutoffs = _claude_recovery_cutoffs(conn)
        recovered = _recover_hapi_success(conn, 'claude', signal_events, complete_sessions, now, host_sessions,
                                          claude_config=config, claude_cutoffs=cutoffs)
        if signals_checked or readings:
            windows = CLAUDE_WINDOWS if signals_checked else (window for window, *_ in readings)
            _publish_claude_refresh(conn, config, now, windows, cutoffs)
        conn.execute('INSERT OR REPLACE INTO claude_quota_sampling VALUES (1,?,?,?)', (missing, now, error))
        if (not recovered and not missing and not error and observation_complete and not batch_banner
                and not any(row['limited'] for row in _claude_window_signals(
                    conn, config, now, 'five_hour', recovery_cutoffs=cutoffs))
                and not _claude_window_signals(conn, config, now, 'seven_day', recovery_cutoffs=cutoffs)):
            total = conn.execute('''SELECT COALESCE(SUM(weighted_tokens),0) FROM claude_usage_ledger
                WHERE recorded_at>? AND recorded_at<=?''', (now-config.window_seconds, now)).fetchone()[0]
            _record_no_banner_observation(conn, 'service', now, total, 'complete_hapi_catalogue', now)
    return evaluate_quota(path, now=now)


def _weekly_snapshot(conn, config, now, recovery_cutoffs=None):
    signals = _claude_window_signals(conn, config, now, 'seven_day', recovery_cutoffs=recovery_cutoffs)
    latest = {row['source']: row for row in signals}
    limits = [row for row in signals if row['limited']]
    until = _hard_limit_until(limits, now)
    evidence = max(limits or list(latest.values()),
                   key=lambda row: (row['utilization_pct'] or 0, row['recorded_at']), default=None)
    pct = 100 if limits else max((row['utilization_pct'] or 0 for row in latest.values()), default=0)
    return dict(utilization_pct=pct, limited=bool(limits), exhausted=bool(limits), exhausted_until=until,
                reset_at=until if limits else evidence['reset_at'] if evidence else None,
                dispatch_only_threshold_pct=config.weekly_dispatch_only_threshold_pct,
                queue_threshold_pct=config.weekly_queue_threshold_pct,
                dispatch_only=bool(limits) or pct >= config.weekly_dispatch_only_threshold_pct,
                blocked=bool(limits) or pct >= config.weekly_queue_threshold_pct,
                source=evidence['source'] if evidence else None,
                recorded_at=evidence['recorded_at'] if evidence else None)


def active_owner_slots(conn, pool, now, window_seconds):
    return [dict(row) for row in conn.execute(f'''SELECT s.task_ref,s.status,i.runtime,
        s.slot_role,s.owner_epoch,i.hapi_session_id,s.current_native_session_id
        FROM (SELECT *, 'owner' AS slot_role FROM owner_slots
              UNION ALL SELECT *, 'secondary_owner' AS slot_role FROM secondary_owner_slots) s
        JOIN owner_instances i USING(task_ref,owner_epoch,slot_role)
        WHERE i.runtime=? AND s.status IN ('ready','held','provisioning','unknown')
        AND NOT EXISTS (SELECT 1 FROM task_lifecycle t WHERE t.task_ref=s.task_ref
                        AND t.terminal_state IN ('closed','completed','cancelled'))
        AND NOT (i.runtime='agy' AND EXISTS (SELECT 1 FROM owner_modes m WHERE m.task_ref=s.task_ref
            AND m.upgraded=1 AND m.upgrade_reason IN ('agy_long_exhausted','operator_upgrade')))
        AND NOT EXISTS (SELECT 1 FROM {pool}_session_activity a WHERE a.hapi_session_id=i.hapi_session_id
            AND a.active=0 AND a.sampled_at>? AND s.current_native_session_id IS NOT NULL)
        AND NOT EXISTS (SELECT 1 FROM operations o WHERE o.operation_id=s.current_operation_id
            AND o.state IN ({','.join('?' for _ in journal.TERMINAL_STATES)}))
        ORDER BY s.slot_role DESC,s.task_ref''',
        (pool, now-window_seconds, *journal.TERMINAL_STATES))]


def _record_owner_activity(path, pool, session_id, active, now):
    config = Config.from_env() if pool == 'claude' else AgyConfig.from_env()
    with journal.transaction(path) as conn:
        released = None
        if not active:
            released = next((slot for slot in active_owner_slots(conn, pool, now, config.window_seconds)
                             if slot['hapi_session_id'] == session_id and slot['current_native_session_id']), None)
        changed = conn.execute(f'''INSERT INTO {pool}_session_activity VALUES (?,?,?)
            ON CONFLICT(hapi_session_id) DO UPDATE SET active=excluded.active,sampled_at=excluded.sampled_at
            WHERE excluded.sampled_at>={pool}_session_activity.sampled_at''',
            (session_id, int(active), now)).rowcount
        if released and changed:
            journal.owner_control_event(conn, 'task', 'owner_exited', task_ref=released['task_ref'],
                                        pool=pool, owner_epoch=released['owner_epoch'], reason='session_inactive')
            journal.owner_control_event(conn, 'pool', 'capacity_available', pool=pool, reason='session_inactive')


def _snapshot(conn, config, now):
    budget = _budget(conn, 'claude', config.token_budget)
    cutoffs = _claude_recovery_cutoffs(conn)
    signals = _claude_window_signals(conn, config, now, 'five_hour', recovery_cutoffs=cutoffs)
    until = _hard_limit_until(signals, now)
    cutoff = now - config.window_seconds
    totals = conn.execute('''SELECT COALESCE(SUM(weighted_tokens),0),
        COALESCE(SUM(CASE WHEN session_kind='managed_owner' THEN weighted_tokens ELSE 0 END),0)
        FROM claude_usage_ledger WHERE recorded_at>?''', (cutoff,)).fetchone()
    effective_budget = _adjust_budget_upward(budget, until is not None, totals[0], pool='claude')
    active = active_owner_slots(conn, 'claude', now, config.window_seconds)
    per_owner = {row[0]: row[1] / effective_budget * 100 for row in conn.execute(
        '''SELECT task_ref,SUM(weighted_tokens) FROM claude_usage_ledger
        WHERE recorded_at>? AND task_ref IS NOT NULL GROUP BY task_ref''', (cutoff,))}
    tokens_pct = totals[0] / effective_budget * 100
    # A later signal from the same source supersedes its previous observation.
    latest = {row['source']: row for row in signals}
    signal_pct = 100 if until is not None else max((row['utilization_pct'] or 0 for row in latest.values()), default=0)
    sample = conn.execute('SELECT * FROM claude_quota_sampling WHERE id=1').fetchone()
    missing = sample['missing_sessions'] if sample else 0
    sampling_error = sample['error'] if sample else None
    has_signal = bool(signal_pct or CLAUDE_STATUSLINE_SOURCE in latest)
    mode = ('five_hour_signal_fallback' if (missing or sampling_error) and has_signal else
            'mixed_signal_and_tokens' if signal_pct > tokens_pct else 'all_claude_sessions')
    utilization = max(tokens_pct, signal_pct)
    # Fail conservatively into dispatch_only when sampling failed or missed ordinary sessions
    # without a five_hour fallback signal; info/knowledge/dispatch/review tools remain open.
    conservative_degrade = bool((missing or sampling_error) and not has_signal)
    weekly = _weekly_snapshot(conn, config, now, cutoffs)
    dispatch = [row['task_ref'] for row in active if conservative_degrade
                or utilization >= config.dispatch_only_threshold_pct
                or weekly['dispatch_only']
                or per_owner.get(row['task_ref'], 0) >= config.per_owner_budget_pct]
    managed_pct = totals[1] / effective_budget * 100
    queued = [dict(row) for row in conn.execute("SELECT task_ref,reason,queued_at FROM owner_quota_queue WHERE pool='claude' ORDER BY queued_at")]
    return dict(utilization_pct=round(utilization, 3), token_utilization_pct=round(tokens_pct, 3),
        weighted_tokens=totals[0], managed_owner_pct=managed_pct, main_reserve_pct=config.main_reserve_pct,
        owner_capacity_remaining_pct=max(0, 100-config.main_reserve_pct-max(managed_pct, utilization)),
        active_opus_owners=len(active), max_concurrent_opus_owners=config.max_concurrent_opus_owners,
        per_owner_pct=per_owner, dispatch_only=dispatch, quota_queued=len(queued), queue=queued,
        estimation_mode=mode, missing_sessions=missing, sampling_error=sample['error'] if sample else None,
        limited=until is not None, exhausted=until is not None, exhausted_until=until,
        window_seconds=config.window_seconds, seven_day=weekly, weekly_dispatch_only=weekly['dispatch_only'],
        **budget, per_owner_budget_pct=config.per_owner_budget_pct,
        dispatch_only_threshold_pct=config.dispatch_only_threshold_pct, queue_threshold_pct=config.queue_threshold_pct,
        coverage_complete=not (missing or sampling_error), sampled_at=sample['sampled_at'] if sample else None,
        no_banner_floor=_no_banner_floor(conn, now, config.window_seconds),
        calibration_diagnostic=dict(row) if (row := conn.execute('''SELECT * FROM claude_calibration_audit
            ORDER BY observed_at DESC LIMIT 1''').fetchone()) else None)


def evaluate_quota(path, now=None, config=None, update_modes=True):
    config, now = config or Config.from_env(), time.time() if now is None else now
    context = journal.transaction(path) if update_modes else journal.connect(path)
    with context as conn:
        snapshot = _snapshot(conn, config, now)
        if update_modes:
            conn.execute("UPDATE owner_quota_modes SET dispatch_only=0 WHERE pool='claude'")
            for task_ref in snapshot['dispatch_only']:
                conn.execute("INSERT OR REPLACE INTO owner_quota_modes (task_ref,dispatch_only,pool) VALUES (?,1,'claude')", (task_ref,))
    return snapshot


def admit(conn, data, pool="claude"):
    """Called inside the same immediate transaction that reserves an Owner slot."""
    from bridge.owner import _admission_config, _admission_key, _service_start
    data = _service_start(conn, data, pool)
    config = AgyConfig.from_env() if pool == 'agy' else Config.from_env()
    snapshot_fn = _agy_snapshot if pool == 'agy' else _snapshot
    now = time.time()
    snapshot = snapshot_fn(conn, config, now)
    active_key = 'active_neon_owners' if pool == 'agy' else 'active_opus_owners'
    concurrency = snapshot['effective_max_concurrent_neon_owners'] if pool == 'agy' else config.max_concurrent_opus_owners
    admission_pct = snapshot['managed_owner_pct'] if pool == 'agy' else snapshot['utilization_pct']
    weekly = snapshot.get('seven_day', {})
    try:
        global_cap = int(os.environ.get('COCODB_OWNER_GLOBAL_MAX_CONCURRENT', '4'))
    except ValueError:
        raise ValueError('invalid_owner_global_max_concurrent') from None
    if global_cap < 1:
        raise ValueError('invalid_owner_global_max_concurrent')
    other_pool = 'claude' if pool == 'agy' else 'agy'
    other_config = Config.from_env() if other_pool == 'claude' else AgyConfig.from_env()
    reason = ('seven_day_limited' if weekly.get('limited') else
              'seven_day_threshold' if weekly.get('blocked') else
              'five_hour_limited' if snapshot['limited'] else
              'probe_failed' if pool == 'agy' and snapshot['probe_failed'] else
              'pool_threshold' if admission_pct >= config.queue_threshold_pct else
              'global_concurrency_cap' if snapshot[active_key] +
              len(active_owner_slots(conn, other_pool, now, other_config.window_seconds)) >= global_cap else
              'concurrency_cap' if snapshot[active_key] >= concurrency else
              ('looper_reserve' if pool == 'agy' else 'main_reserve') if snapshot['owner_capacity_remaining_pct'] <= 0 else None)
    safe = _admission_config(data)
    old = conn.execute('SELECT * FROM owner_quota_queue WHERE pool=? AND task_ref=?',
                       (pool, data['task_ref'])).fetchone()
    if old:
        previous = _admission_config(json.loads(old['start_json']))
        if _admission_key(previous) != _admission_key(safe):
            return dict(status='quota_queued', reason=reason or old['reason'],
                        quota=snapshot, owner_mode=data['owner_mode'])
        if not all(key in safe and safe[key] == value for key, value in previous.items()):
            raise ValueError('quota_queue_request_conflict')
    if reason:
        queued_at = conn.execute('''SELECT queued_at FROM owner_admission_intents
            WHERE (task_ref,slot_role,ticket_id,assignment_id,input_id)=(?,?,?,?,?)''', _admission_key(data)).fetchone()
        conn.execute('''INSERT INTO owner_quota_queue (task_ref,start_json,reason,queued_at,pool) VALUES (?,?,?,?,?)
            ON CONFLICT(pool,task_ref) DO UPDATE SET reason=excluded.reason''',
            (data['task_ref'], json.dumps(safe, ensure_ascii=False), reason, queued_at[0] if queued_at else now, pool))
        return dict(status='quota_queued', reason=reason, quota=snapshot_fn(conn, config, now), owner_mode=data['owner_mode'])
    conn.execute('DELETE FROM owner_quota_queue WHERE pool=? AND task_ref=?', (pool, data['task_ref']))
    return None


def reset_turn(path, session_id, turn_id=None):
    with journal.transaction(path) as conn:
        _reset_turn(conn, session_id, turn_id)


def _reset_turn(conn, session_id, turn_id):
    conn.execute('INSERT OR REPLACE INTO owner_tool_turns VALUES (?,?,0,0,0,0)', (session_id, turn_id))


INFORMATION_PREFIXES = ('mcp__qmd__', 'mcp__agentsdb_code__', 'mcp__mcpvault__',
                        'mcp__codex_apps__aofc_tunnel_', 'mcp__obsidian-mcp-guard__', 'mcp__obsidian_mcp_guard__', 'mcp__cursor__')


GIT_BRANCH_READONLY_FLAGS = frozenset({'-a', '--all', '-r', '--remotes', '-l', '--list', '-v', '-vv',
                                       '--verbose', '--show-current', '--merged', '--no-merged',
                                       '--contains', '--no-contains'})


def _bash_action(command):
    try:
        shlex.split(command)
    except ValueError:
        return 'edit'
    # Split shell compound commands and classify every segment. A dispatch or
    # git inspection followed by a mutation must not inherit the allowlist.
    segments = re.split(r'\s*(?:&&|\|\||;|\n|\|)\s*', command)
    kinds = []
    for segment in segments:
        try:
            parts = shlex.split(segment)
        except ValueError:
            kinds.append('edit')
            continue
        if not parts:
            continue
        executable = os.path.basename(parts[0])
        redirects = re.findall(r'(?<![<0-9])>{1,2}(?![>&])\s*("[^"]*"|\'[^\']*\'|[^\s;|]+)', segment)
        targets = [target.strip("\'\"") for target in redirects]
        scratch_redirects = targets and all(os.path.normpath(target).startswith('/tmp/') or target == '/dev/null' for target in targets)
        mutation = bool(targets and not scratch_redirects or re.search(
            r'\bsed\s+[^;]*(?:-i|--in-place)|\bdd\s+[^;]*of=', segment))
        if executable == 'tee':
            outputs = [part for part in parts[1:] if not part.startswith('-')]
            mutation |= not outputs or not all(os.path.normpath(part).startswith('/tmp/') or part == '/dev/null' for part in outputs)
        if mutation or executable == 'git' and any(x == '--output' or x.startswith('--output=') for x in parts):
            kinds.append('edit')
        elif executable == 'tee':
            kinds.append('allow')
        elif executable in ('cocodb-bridge', 'cocodb-bridge-sa', 'hapi', 'qmd', 'pwd', 'which', 'command', 'echo', 'printf', 'true'):
            kinds.append('allow')
        elif executable == 'git' and len(parts) > 1 and parts[1] in ('status', 'diff', 'log', 'show', 'rev-parse') and not any(
                flag in parts for flag in ('--output',)) and not any(x.startswith('--output=') for x in parts):
            kinds.append('allow')
        elif executable == 'git' and len(parts) > 1 and parts[1] == 'branch':
            kinds.append('allow' if all(arg in GIT_BRANCH_READONLY_FLAGS for arg in parts[2:]) else 'edit')
        elif re.search(r'\b(pytest|unittest|make|ninja|meson|cmake|cargo|npm|pnpm|yarn|go\s+test)\b', segment):
            kinds.append('long')
        elif executable in ('cat', 'head', 'tail', 'rg', 'grep', 'find', 'ls', 'sed', 'awk', 'wc', 'stat', 'file', 'nl'):
            non_flags = [x for x in parts[1:] if not x.startswith('-') and x not in ('2>&1', '1>&2')]
            kinds.append('allow' if executable in ('cat', 'head', 'tail') and non_flags and all(
                os.path.basename(x) in ('REVIEW.md', 'RESULT.md', 'DESIGN.md') for x in non_flags) else 'read')
        else:
            # Fail closed on unrecognized executables (e.g. curl -o, python3 script.py, node build.js).
            kinds.append('edit')
    return 'edit' if 'edit' in kinds else 'long' if 'long' in kinds else 'read' if 'read' in kinds else 'allow'


def tool_decision(path, actor, payload):
    """Quota policy is additional to identity, readiness and hold gates."""
    payload = gate.normalize_payload(payload)
    tool = payload.get('tool_name', '')
    # Information, knowledge retrieval, and orchestration MCP tools never touch DB locks or block.
    if not tool or tool.startswith(INFORMATION_PREFIXES) or tool in ('WebSearch', 'WebFetch', 'ToolSearch', 'TodoWrite'):
        return None
    args = payload.get('tool_input') or {}
    if tool in ('Edit', 'Write', 'MultiEdit', 'NotebookEdit'):
        action = 'edit'
    elif tool in ('Read', 'Grep', 'Glob'):
        action = 'read'
    elif tool == 'Bash':
        action = _bash_action(args.get('command', ''))
    else:
        action = 'edit'
    review = action == 'read' and os.path.basename(str(args.get('file_path', args.get('path', '')))) in ('REVIEW.md', 'RESULT.md', 'DESIGN.md')
    if action == 'allow' or review:
        return None
    try:
        with journal.connect(path) as conn:
            instance = conn.execute('SELECT runtime FROM owner_instances WHERE hapi_session_id=?', (actor['hapi_session_id'],)).fetchone()
            if not instance or instance[0] not in ('claude', 'agy') or (instance[0] == 'claude' and actor.get('slot_role', 'owner') != 'owner'):
                return None
            pool = instance[0]
            mode_row = conn.execute('SELECT dispatch_only FROM owner_quota_modes WHERE pool=? AND task_ref=?', (pool, actor['task_ref'])).fetchone()
        snapshot = (evaluate_agy_quota if pool == 'agy' else evaluate_quota)(path, update_modes=False)
    except journal.sqlite3.OperationalError:
        if action == 'read':
            return None
        return gate.block('PreToolUse', 'Owner quota state unavailable')
    is_dispatch_only = bool((mode_row and mode_row[0]) or actor['task_ref'] in snapshot['dispatch_only'])
    session = actor['hapi_session_id']
    row = {'read_calls': 0, 'read_bytes': 0}
    try:
        with journal.transaction(path) as conn:
            conn.execute('INSERT OR IGNORE INTO owner_tool_turns VALUES (?,NULL,0,0,0,0)', (session,))
            if action == 'read':
                size = args.get('bytes', args.get('byte_count', 0))
                size = size if type(size) is int and size >= 0 else 0
                filename = args.get('file_path')
                if not size and isinstance(filename, str):
                    try:
                        filename = os.path.join(payload.get('cwd', ''), filename)
                        size = os.stat(filename).st_size
                        if type(args.get('limit')) is int:
                            size = min(size, max(0, args['limit']) * 160)
                    except OSError:
                        pass
                conn.execute('UPDATE owner_tool_turns SET read_calls=read_calls+1,read_bytes=read_bytes+? WHERE hapi_session_id=?', (size, session))
            if action in ('edit', 'long'):
                column = 'edit_calls' if action == 'edit' else 'long_commands'
                conn.execute(f'UPDATE owner_tool_turns SET {column}={column}+1 WHERE hapi_session_id=?', (session,))
            row = dict(conn.execute('SELECT * FROM owner_tool_turns WHERE hapi_session_id=?', (session,)).fetchone())
    except journal.sqlite3.OperationalError:
        # Never turn transient SQLite lock contention into a false block on read tools.
        if action == 'read':
            return None
    excess = action in ('edit', 'long') or (action == 'read' and (row['read_calls'] > 3 or row['read_bytes'] > 40960))
    if not excess:
        return None
    reason = ('Neon' if pool == 'agy' else 'Opus') + ' Owner 请将编码下放 sol、机械工作下放 luna、批量读取下放 flash、独立审阅下放 crossreview_small。'
    if is_dispatch_only:
        return gate.block('PreToolUse', 'dispatch_only：' + reason)
    return {'systemMessage': reason, 'hookSpecificOutput': {'hookEventName': 'PreToolUse', 'additionalContext': reason}}


def record_agy_signal(path, source, utilization_pct=None, reset_at=None, limited=False,
                      recorded_at=None, note='five_hour'):
    _record_pool_signal(path, 'agy', source, utilization_pct, reset_at, limited, recorded_at, note)


def _is_user_message(message):
    if not isinstance(message, dict):
        return False
    if message.get('role') in ('user', 'human') or message.get('type') in ('user', 'human'):
        return True
    content = message.get('content')
    if isinstance(content, str):
        try:
            content = json.loads(content)
        except ValueError:
            return False
    return isinstance(content, dict) and (
        content.get('role') in ('user', 'human') or content.get('type') in ('user', 'human')
    )


_CLAUDE_LIMIT_TEXT_RE = re.compile(r"5[- ]hour limit reached|you['’]ve hit your limit", re.I)
_CLAUDE_BANNER_RE = re.compile(r"^(?:⚠\ufe0f?\s*)?(?:5[- ]hour limit reached|you['’]ve hit your limit)\b", re.I)
_AGY_BANNER_RE = re.compile(r'^⚠\ufe0f?\s*(?:(?:Individual\s+)?quota\s+reached|usage\s+limit\s+reached)\b', re.I)
_AGY_PROSE_TYPES = frozenset({'reasoning', 'tool-call', 'tool-call-result', 'message', 'thinking', 'text', 'round-summary'})
_AGY_LIMIT_TEXT_RE = re.compile(
    r'quota\s*(?:exhausted|exceeded|limit|reached)|rate[ _-]?limit|resets?\s+in\s+\d'
    r'|(?:\bhttp\s*|status[:=\s]+|\berror[:=\s]+|^)\s*429\b|TooManyRequests|RESOURCE_EXHAUSTED|usage\s+limit',
    re.I,
)


def _agy_signals(path, source, value, observed):
    for obj in _objects(value):
        nested = obj.get('five_hour')
        signal = nested if isinstance(nested, dict) else obj
        pct = signal.get('utilization_pct', signal.get('utilizationPct', signal.get('utilization')))
        if pct is not None and float(pct) <= 1 and 'utilization_pct' not in signal and 'utilizationPct' not in signal:
            pct = float(pct) * 100
        limited = signal.get('limited', signal.get('isLimited',
            signal.get('status') in ('rejected', 'limited', 'exceeded', 'quota_exceeded', 'rate_limit_exceeded')))
        reset = signal.get('reset_at', signal.get('resetsAt', signal.get('resetAt')))
        text = obj.get('text', obj.get('message', obj.get('error', '')))
        text = text if isinstance(text, str) else ''
        scan_text = (obj.get('type') not in _AGY_PROSE_TYPES or bool(obj.get('is_error'))
                     or 'error' in obj or _AGY_BANNER_RE.match(text.strip()))
        match = _AGY_LIMIT_TEXT_RE.search(text) if (scan_text and text) else None
        if match or obj.get('status') == 429 or obj.get('code') in (429, '429', 'TooManyRequests', 'RESOURCE_EXHAUSTED'):
            limited = True
        if pct is not None or limited or reset is not None or 'limited' in signal or 'isLimited' in signal:
            record_agy_signal(path, source, pct, reset, limited, observed, text or 'five_hour')


def record_agy_messages(path, session_id, task_ref, messages, model='gemini-neon', signal_events=None):
    found = False
    for message in messages:
        if _is_user_message(message):
            continue
        identity = message.get('uuid', message.get('id'))
        observed = timestamp(message.get('createdAt', message.get('timestamp')))
        for obj in _objects(message.get('content', message)):
            usage = obj.get('agy_usage', obj.get('usage'))
            if not identity or not isinstance(usage, dict) or obj.get('type') == 'result':
                continue
            if not any(key in usage for key in ('input_tokens', 'output_tokens', 'inputTokens', 'outputTokens',
                                                'thinking_tokens', 'thinkingTokens')):
                continue
            values = [usage.get(key, usage.get(alias, 0)) for key, alias in (
                ('input_tokens', 'inputTokens'), ('output_tokens', 'outputTokens'),
                ('thinking_tokens', 'thinkingTokens'), ('cache_read_tokens', 'cacheReadTokens'))]
            if any(type(value) is not int or value < 0 for value in values):
                continue
            resolved_model = obj.get('model') or model or 'gemini-neon'
            if not re.fullmatch(r'gemini-[A-Za-z0-9_.-]+', resolved_model):
                continue
            journal.record_agy_usage(path, session_id, str(identity), task_ref, resolved_model,
                                     *values, observed_at=observed)
            found = True
            break
    for message in messages:
        if not _is_user_message(message):
            event = (path, 'hapi:' + session_id, message,
                     timestamp(message.get('createdAt', message.get('timestamp'))))
            if signal_events is None:
                _agy_signals(*event)
            else:
                signal_events.append(event)
    return found


def _agy_session_updated_at(value):
    """HAPI seconds, milliseconds or ISO dates; unknown dates cannot prune usage."""
    try:
        if isinstance(value, str):
            value = value.strip()
            try:
                value = float(value)
            except ValueError:
                parsed = datetime.fromisoformat(value.replace('Z', '+00:00'))
                return parsed.replace(tzinfo=parsed.tzinfo or timezone.utc).timestamp()
        if type(value) not in (int, float):
            return None
        return timestamp(value)
    except (ValueError, TypeError, OverflowError, OSError):
        return None


def _agy_has_assistant_turn(messages):
    return any(not _is_user_message(message) and any(
        obj.get('role') in ('assistant', 'agent') or obj.get('type') == 'assistant'
        or isinstance(obj.get('agy_usage', obj.get('usage')), dict)
        for obj in _objects(message)) for message in messages)


def sync_agy_usage(path, client, now=None):
    """Sample the full HAPI catalogue, including ordinary unbound agy sessions."""
    now = time.time() if now is None else now
    missing, error = 0, None
    signal_events = []
    complete_sessions = set()
    try:
        result = client.get('/api/sessions')
        sessions = result.get('sessions', []) if isinstance(result, dict) else result
        if not isinstance(sessions, list) or isinstance(result, dict) and 'sessions' not in result:
            raise ValueError('session_catalogue_unavailable')
        with journal.connect(path) as conn:
            managed = {row['hapi_session_id']: row['task_ref'] for row in conn.execute(
                "SELECT hapi_session_id,task_ref FROM owner_instances WHERE runtime='agy'")}
        for session in sessions:
            meta = session.get('metadata') or {}
            model = str(session.get('model') or meta.get('model') or '')
            flavor = session.get('flavor', meta.get('flavor'))
            if flavor != 'agy':
                continue
            sid = session.get('id', session.get('sessionId'))
            if not sid:
                error = 'session_id_missing'
                continue
            if sid in managed and type(session.get('active')) is bool:
                _record_owner_activity(path, 'agy', sid, session['active'], now)
            updated = _agy_session_updated_at(session.get('updatedAt'))
            if session.get('active') is False and updated is not None and updated < now - AgyConfig.from_env().window_seconds:
                continue
            signal_events.append((path, 'hapi:' + sid, {k: v for k, v in session.items() if k != 'messages'}, now))
            found, saw_assistant = False, False
            try:
                for messages in _message_pages(client, sid, now - AgyConfig.from_env().window_seconds):
                    saw_assistant = _agy_has_assistant_turn(messages) or saw_assistant
                    found = record_agy_messages(path, sid, managed.get(sid), messages, model, signal_events=signal_events) or found
                complete_sessions.add(sid)
                # Empty/user-only sessions have consumed no assistant tokens.
                if saw_assistant and not found and sid not in managed:
                    missing += 1
            except (hapi.HapiError, ValueError, KeyError, TypeError, OverflowError, OSError) as exc:
                if saw_assistant and sid not in managed:
                    missing += 1
                error = type(exc).__name__
    except (hapi.HapiError, ValueError, KeyError, IndexError, TypeError) as exc:
        error = type(exc).__name__
    # Usage from every session/page must be available before freezing limit samples.
    for event in sorted(signal_events, key=lambda event: event[3]):
        try:
            _agy_signals(*event)
        except (ValueError, KeyError, TypeError):
            error = 'signal_parse_failed'
            complete_sessions.clear()  # An unparsed signal may contain a newer pool limit.
    with journal.transaction(path) as conn:
        recovered = _recover_hapi_success(conn, 'agy', signal_events, complete_sessions, now)
        if not error and not recovered:
            _publish_agy_reset(conn, now)
        conn.execute('INSERT OR REPLACE INTO agy_quota_sampling VALUES (1,?,?,?)', (missing, now, error))
    return evaluate_agy_quota(path, now=now)


def _agy_snapshot(conn, config, now):
    budget = _budget(conn, 'agy', config.token_budget)
    until = exhausted_until(conn, 'agy', now)
    cutoff = now - config.window_seconds
    totals = conn.execute('''SELECT COALESCE(SUM((input_tokens + output_tokens*5 + thinking_tokens*5 + cache_read_tokens*0.1)),0),
        COALESCE(SUM(CASE WHEN task_ref IS NOT NULL THEN (input_tokens + output_tokens*5 + thinking_tokens*5 + cache_read_tokens*0.1) ELSE 0 END),0)
        FROM agy_usage_ledger WHERE observed_at>?''', (cutoff,)).fetchone()
    effective_budget = _adjust_budget_upward(budget, until is not None, totals[0])
    active = active_owner_slots(conn, 'agy', now, config.window_seconds)
    per_owner = {row[0]: row[1] / effective_budget * 100 for row in conn.execute(
        '''SELECT task_ref,SUM((input_tokens + output_tokens*5 + thinking_tokens*5 + cache_read_tokens*0.1)) FROM agy_usage_ledger
        WHERE observed_at>? AND task_ref IS NOT NULL GROUP BY task_ref''', (cutoff,))}
    tokens_pct = totals[0] / effective_budget * 100
    signals = _active_signals(conn, 'agy', now, config.window_seconds)
    # A later signal from the same source supersedes its previous observation.
    latest = {row['source']: row for row in signals}
    signal_pct = 100 if until is not None else max((row['utilization_pct'] or 0 for row in latest.values()), default=0)
    sample = conn.execute('SELECT * FROM agy_quota_sampling WHERE id=1').fetchone()
    missing = sample['missing_sessions'] if sample else 0
    sampling_error = sample['error'] if sample else None
    mode = ('five_hour_signal_fallback' if missing and signal_pct else
            'mixed_signal_and_tokens' if signal_pct > tokens_pct else 'all_agy_sessions')
    utilization = max(tokens_pct, signal_pct)
    # Fail conservatively into dispatch_only when sampling failed or missed ordinary sessions
    # without a five_hour fallback signal; info/knowledge/dispatch/review tools remain open.
    conservative_degrade = bool((missing or sampling_error) and not signal_pct)
    dispatch = [row['task_ref'] for row in active if conservative_degrade
                or utilization >= config.dispatch_only_threshold_pct
                or per_owner.get(row['task_ref'], 0) >= config.per_owner_budget_pct]
    managed_pct = totals[1] / effective_budget * 100
    # Account-wide pressure lowers throughput but always leaves one Owner slot.
    concurrency_degraded = utilization >= 85
    effective_concurrency = 1 if concurrency_degraded else config.max_concurrent_neon_owners
    probe = conn.execute("SELECT * FROM quota_probe_state WHERE pool='agy'").fetchone()
    probe_failed = bool(probe and probe['last_outcome'] == 'probe_failed'
                        and cutoff < probe['last_probe_at'] <= now
                        and probe['last_probe_at'] > _recovered_at(conn, 'agy'))
    queued = [dict(row) for row in conn.execute("SELECT task_ref,reason,queued_at FROM owner_quota_queue WHERE pool='agy' ORDER BY queued_at")]
    return dict(utilization_pct=round(utilization, 3), token_utilization_pct=round(tokens_pct, 3),
        pool_utilization_pct=round(utilization, 3), admission_utilization_pct=managed_pct,
        weighted_tokens=totals[0], managed_owner_pct=managed_pct, looper_reserve_pct=config.looper_reserve_pct,
        owner_capacity_remaining_pct=max(0, 100-config.looper_reserve_pct-managed_pct),
        active_neon_owners=0 if until is not None else len(active),
        max_concurrent_neon_owners=config.max_concurrent_neon_owners,
        effective_max_concurrent_neon_owners=effective_concurrency,
        concurrency_degraded=concurrency_degraded,
        concurrency_degradation_reason='pool_utilization_gte_85' if concurrency_degraded else None,
        probe_failed=probe_failed, probe_error=probe['last_error'] if probe_failed else None,
        budget_floor=config.token_budget, budget_floor_basis=AGY_BUDGET_FLOOR_BASIS,
        per_owner_pct=per_owner, dispatch_only=dispatch, quota_queued=len(queued), queue=queued,
        estimation_mode=mode, missing_sessions=missing, sampling_error=sample['error'] if sample else None,
        limited=until is not None, exhausted=until is not None or probe_failed, exhausted_until=until,
        window_seconds=config.window_seconds,
        **budget, per_owner_budget_pct=config.per_owner_budget_pct,
        dispatch_only_threshold_pct=config.dispatch_only_threshold_pct, queue_threshold_pct=config.queue_threshold_pct,
        coverage_complete=not (missing or sampling_error), sampled_at=sample['sampled_at'] if sample else None)



def evaluate_agy_quota(path, now=None, config=None, update_modes=True):
    config, now = config or AgyConfig.from_env(), time.time() if now is None else now
    context = journal.transaction(path) if update_modes else journal.connect(path)
    with context as conn:
        snapshot = _agy_snapshot(conn, config, now)
        if update_modes:
            conn.execute("UPDATE owner_quota_modes SET dispatch_only=0 WHERE pool='agy'")
            for task_ref in snapshot['dispatch_only']:
                conn.execute("INSERT OR REPLACE INTO owner_quota_modes (task_ref,dispatch_only,pool) VALUES (?,1,'agy')", (task_ref,))
    return snapshot


def admit_agy(conn, data):
    return admit(conn, data, pool='agy')
