from dataclasses import dataclass, field
from datetime import datetime
from typing import Optional


@dataclass
class Credentials:
    """cTrader API application + account credentials."""
    client_id: str
    client_secret: str
    access_token: str
    account_id: int
    host: str
    port: int


@dataclass
class SpotPrice:
    """Real-time spot price for a symbol."""
    symbol_id: int
    symbol_name: str
    bid: float
    ask: float
    timestamp: datetime

    @property
    def spread(self) -> float:
        return round(self.ask - self.bid, 5)


@dataclass
class Trade:
    """A closed trade from account history."""
    position_id: int
    symbol_id: int
    symbol_name: str
    direction: str          # "BUY" or "SELL"
    volume: float           # in lots
    entry_price: float
    close_price: float
    profit: float           # in account currency
    commission: float
    swap: float
    open_time: datetime
    close_time: datetime

    @property
    def net_profit(self) -> float:
        return round(self.profit - abs(self.commission) - abs(self.swap), 2)

    @property
    def duration_minutes(self) -> float:
        delta = self.close_time - self.open_time
        return round(delta.total_seconds() / 60, 1)


@dataclass
class Trendbar:
    """OHLCV bar for a symbol."""
    symbol_id: int
    period: str             # e.g. "M1", "H1", "D1"
    open: float
    high: float
    low: float
    close: float
    volume: int
    timestamp: datetime


@dataclass
class AccountInfo:
    """Basic account metadata."""
    account_id: int
    broker_name: str
    currency: str
    balance: float
    equity: float
    leverage: int
    is_live: bool