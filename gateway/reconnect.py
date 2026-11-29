"""Reliability timers and retry/backoff policy from PROTOCOL.md."""

ACK_TIMEOUT_SECONDS = 2
MAX_REQUEST_RETRIES = 2
HEARTBEAT_INTERVAL_SECONDS = 5
MAX_MISSED_PONGS = 3
HANDSHAKE_TIMEOUT_SECONDS = 3
INITIAL_RECONNECT_DELAY_SECONDS = 1
MAX_RECONNECT_DELAY_SECONDS = 8


def next_reconnect_delay(current: int) -> int:
    """Return the next exponential reconnect delay, capped at eight seconds."""
    return min(max(current, INITIAL_RECONNECT_DELAY_SECONDS) * 2, MAX_RECONNECT_DELAY_SECONDS)
