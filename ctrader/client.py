import os
import json
from datetime import datetime, timezone
from typing import Callable, Optional

from ctrader_open_api import Client, Protobuf, TcpProtocol, EndPoints
from ctrader_open_api.messages.OpenApiCommonMessages_pb2 import ProtoHeartbeatEvent
from ctrader_open_api.messages.OpenApiMessages_pb2 import (
    ProtoOAApplicationAuthReq,
    ProtoOAApplicationAuthRes,
    ProtoOAAccountAuthReq,
    ProtoOAAccountAuthRes,
    ProtoOADealListReq,
    ProtoOADealListRes,
    ProtoOAGetTrendbarsReq,
    ProtoOAGetTrendbarsRes,
    ProtoOASymbolsListReq,
    ProtoOASymbolsListRes,
    ProtoOATraderReq,
    ProtoOATraderRes,
)
from ctrader_open_api.messages.OpenApiModelMessages_pb2 import (
    ProtoOAPayloadType,
    ProtoOATrendbarPeriod,
)
from dotenv import load_dotenv
from twisted.internet import reactor, defer

from ctrader.models import AccountInfo, Credentials, Trade, Trendbar
from ctrader.streaming import SpotStreamer

load_dotenv()


class CTraderClient:
    """
    Async cTrader Open API client.

    Handles:
        - Application + account authentication
        - Historical trade (deal) fetching with rate limiting
        - Trendbar (OHLCV) fetching
        - Symbol list fetching
        - Real-time spot price streaming via SpotStreamer
        - Heartbeat handling

    Usage:
        client = CTraderClient.from_env(live=False)
        client.connect(on_ready=my_callback)
        reactor.run()
    """

    HISTORICAL_RATE_LIMIT = 5   # requests/sec for historical data
    MAX_DEALS_PER_REQUEST = 100  # cTrader API limit per request

    def __init__(self, credentials: Credentials):
        self.credentials = credentials
        self._client: Optional[Client] = None
        self._streamer: Optional[SpotStreamer] = None
        self._symbol_map: dict[int, str] = {}
        self._on_ready: Optional[Callable] = None
        self._on_disconnected: Optional[Callable] = None

    # ------------------------------------------------------------------
    # Factory
    # ------------------------------------------------------------------

    @classmethod
    def from_env(cls, live: bool = False) -> "CTraderClient":
        """Build credentials from environment variables."""
        host = EndPoints.PROTOBUF_LIVE_HOST if live else EndPoints.PROTOBUF_DEMO_HOST
        credentials = Credentials(
            client_id=os.getenv("CTRADER_CLIENT_ID", ""),
            client_secret=os.getenv("CTRADER_CLIENT_SECRET", ""),
            access_token=os.getenv("CTRADER_ACCESS_TOKEN", ""),
            account_id=int(os.getenv("CTRADER_ACCOUNT_ID", "0")),
            host=host,
            port=EndPoints.PROTOBUF_PORT,
        )
        return cls(credentials)

    # ------------------------------------------------------------------
    # Connection
    # ------------------------------------------------------------------

    def connect(
        self,
        on_ready: Optional[Callable] = None,
        on_disconnected: Optional[Callable] = None,
    ) -> None:
        """Connect to cTrader API and authenticate. Starts Twisted reactor loop."""
        self._on_ready = on_ready
        self._on_disconnected = on_disconnected

        self._client = Client(
            self.credentials.host,
            self.credentials.port,
            TcpProtocol,
        )
        self._client.setConnectedCallback(self._on_connected)
        self._client.setDisconnectedCallback(self._on_disconnected_internal)
        self._client.setMessageReceivedCallback(self._on_message)
        self._client.startService()

    def disconnect(self) -> None:
        """Stop the client and reactor."""
        if self._client:
            self._client.stopService()
        if reactor.running:
            reactor.stop()

    # ------------------------------------------------------------------
    # Internal callbacks
    # ------------------------------------------------------------------

    def _on_connected(self, client: Client) -> None:
        print("[CTraderClient] Connected — authenticating application...")
        self._auth_application()

    def _on_disconnected_internal(self, client: Client, reason) -> None:
        print(f"[CTraderClient] Disconnected: {reason}")
        if self._on_disconnected:
            self._on_disconnected(reason)

    def _on_message(self, client: Client, message) -> None:
        """Route all incoming messages."""
        payload_type = message.payloadType

        # Heartbeat — respond to keep connection alive
        if payload_type == ProtoHeartbeatEvent().payloadType:
            self._client.send(ProtoHeartbeatEvent())
            return

        # Spot price events — delegate to streamer
        if payload_type == ProtoOAPayloadType.PROTO_OA_SPOT_EVENT:
            if self._streamer:
                self._streamer.handle_message(message)
            return

    # ------------------------------------------------------------------
    # Authentication
    # ------------------------------------------------------------------

    def _auth_application(self) -> None:
        """Step 1 — authenticate the application with client ID + secret."""
        request = ProtoOAApplicationAuthReq()
        request.clientId = self.credentials.client_id
        request.clientSecret = self.credentials.client_secret
        deferred = self._client.send(request)
        deferred.addCallbacks(self._on_app_auth, self._on_error)

    def _on_app_auth(self, message) -> None:
        print("[CTraderClient] Application authenticated — authenticating account...")
        self._auth_account()

    def _auth_account(self) -> None:
        """Step 2 — authenticate the trading account with the access token."""
        request = ProtoOAAccountAuthReq()
        request.ctidTraderAccountId = self.credentials.account_id
        request.accessToken = self.credentials.access_token
        deferred = self._client.send(request)
        deferred.addCallbacks(self._on_account_auth, self._on_error)

    def _on_account_auth(self, message) -> None:
        print(f"[CTraderClient] Account {self.credentials.account_id} authenticated ✓")
        if self._on_ready:
            self._on_ready(self)

    # ------------------------------------------------------------------
    # Symbols
    # ------------------------------------------------------------------

    def fetch_symbols(self) -> defer.Deferred:
        """Fetch all available symbols for this account."""
        request = ProtoOASymbolsListReq()
        request.ctidTraderAccountId = self.credentials.account_id
        deferred = self._client.send(request)
        deferred.addCallbacks(self._on_symbols, self._on_error)
        return deferred

    def _on_symbols(self, message) -> dict[int, str]:
        extracted = Protobuf.extract(message)
        self._symbol_map = {s.symbolId: s.symbolName for s in extracted.symbol}
        if self._streamer:
            self._streamer.set_symbol_map(self._symbol_map)
        print(f"[CTraderClient] Loaded {len(self._symbol_map)} symbols")
        return self._symbol_map

    # ------------------------------------------------------------------
    # Account info
    # ------------------------------------------------------------------

    def fetch_account_info(self) -> defer.Deferred:
        """Fetch basic account metadata."""
        request = ProtoOATraderReq()
        request.ctidTraderAccountId = self.credentials.account_id
        deferred = self._client.send(request)
        deferred.addCallbacks(self._on_account_info, self._on_error)
        return deferred

    def _on_account_info(self, message) -> AccountInfo:
        t = Protobuf.extract(message).trader
        info = AccountInfo(
            account_id=t.ctidTraderAccountId,
            broker_name=t.brokerName,
            currency=t.depositAsset.name if t.HasField("depositAsset") else "USD",
            balance=t.balance / 100,
            equity=t.balance / 100,
            leverage=t.leverageInCents // 100,
            is_live=not t.isLimitedRisk,
        )
        return info

    # ------------------------------------------------------------------
    # Historical trades (deals)
    # ------------------------------------------------------------------

    def fetch_trades(
        self,
        from_dt: datetime,
        to_dt: datetime,
        on_trades: Optional[Callable[[list[Trade]], None]] = None,
    ) -> defer.Deferred:
        """
        Fetch closed deals between from_dt and to_dt.
        Handles pagination automatically (100 deals per request).
        """
        from_ts = int(from_dt.timestamp() * 1000)
        to_ts = int(to_dt.timestamp() * 1000)
        all_trades: list[Trade] = []

        def fetch_chunk(from_timestamp: int) -> defer.Deferred:
            request = ProtoOADealListReq()
            request.ctidTraderAccountId = self.credentials.account_id
            request.fromTimestamp = from_timestamp
            request.toTimestamp = to_ts
            request.maxRows = self.MAX_DEALS_PER_REQUEST
            d = self._client.send(request)
            d.addCallbacks(handle_chunk, self._on_error)
            return d

        def handle_chunk(message) -> None:
            extracted = Protobuf.extract(message)
            deals = extracted.deal

            for deal in deals:
                if deal.dealStatus != 2:  # 2 = FILLED (closed)
                    continue
                trade = Trade(
                    position_id=deal.positionId,
                    symbol_id=deal.symbolId,
                    symbol_name=self._symbol_map.get(deal.symbolId, str(deal.symbolId)),
                    direction="BUY" if deal.tradeSide == 1 else "SELL",
                    volume=deal.volume / 100,
                    entry_price=deal.executionPrice,
                    close_price=deal.executionPrice,
                    profit=deal.closePositionDetail.grossProfit / 100 if deal.HasField("closePositionDetail") else 0.0,
                    commission=deal.commission / 100,
                    swap=deal.closePositionDetail.swap / 100 if deal.HasField("closePositionDetail") else 0.0,
                    open_time=datetime.fromtimestamp(deal.createTimestamp / 1000, tz=timezone.utc),
                    close_time=datetime.fromtimestamp(deal.executionTimestamp / 1000, tz=timezone.utc),
                )
                all_trades.append(trade)

            if len(deals) == self.MAX_DEALS_PER_REQUEST:
                # More pages — fetch next chunk from last deal timestamp
                last_ts = deals[-1].executionTimestamp + 1
                reactor.callLater(1 / self.HISTORICAL_RATE_LIMIT, fetch_chunk, last_ts)
            else:
                print(f"[CTraderClient] Fetched {len(all_trades)} trades total")
                if on_trades:
                    on_trades(all_trades)

        return fetch_chunk(from_ts)

    # ------------------------------------------------------------------
    # Trendbars (OHLCV)
    # ------------------------------------------------------------------

    def fetch_trendbars(
        self,
        symbol_id: int,
        period: str,
        from_dt: datetime,
        to_dt: datetime,
    ) -> defer.Deferred:
        """
        Fetch OHLCV bars for a symbol.
        period: 'M1' | 'M5' | 'M15' | 'M30' | 'H1' | 'H4' | 'D1' | 'W1' | 'MN1'
        """
        period_map = {
            "M1": ProtoOATrendbarPeriod.M1,
            "M5": ProtoOATrendbarPeriod.M5,
            "M15": ProtoOATrendbarPeriod.M15,
            "M30": ProtoOATrendbarPeriod.M30,
            "H1": ProtoOATrendbarPeriod.H1,
            "H4": ProtoOATrendbarPeriod.H4,
            "D1": ProtoOATrendbarPeriod.D1,
            "W1": ProtoOATrendbarPeriod.W1,
            "MN1": ProtoOATrendbarPeriod.MN1,
        }
        request = ProtoOAGetTrendbarsReq()
        request.ctidTraderAccountId = self.credentials.account_id
        request.symbolId = symbol_id
        request.period = period_map.get(period, ProtoOATrendbarPeriod.H1)
        request.fromTimestamp = int(from_dt.timestamp() * 1000)
        request.toTimestamp = int(to_dt.timestamp() * 1000)
        deferred = self._client.send(request)
        deferred.addCallbacks(
            lambda msg: self._on_trendbars(msg, symbol_id, period),
            self._on_error,
        )
        return deferred

    def _on_trendbars(self, message, symbol_id: int, period: str) -> list[Trendbar]:
        extracted = Protobuf.extract(message)
        bars = []
        for bar in extracted.trendbar:
            bars.append(Trendbar(
                symbol_id=symbol_id,
                period=period,
                open=bar.low / 100000 + bar.deltaOpen / 100000,
                high=bar.low / 100000 + bar.deltaHigh / 100000,
                low=bar.low / 100000,
                close=bar.low / 100000 + bar.deltaClose / 100000,
                volume=bar.volume,
                timestamp=datetime.fromtimestamp(bar.utcTimestampInMinutes * 60, tz=timezone.utc),
            ))
        return bars

    # ------------------------------------------------------------------
    # Streaming
    # ------------------------------------------------------------------

    def get_streamer(self) -> SpotStreamer:
        """Get or create the SpotStreamer for this client."""
        if not self._streamer:
            self._streamer = SpotStreamer(self._client, self.credentials.account_id)
            self._streamer.set_symbol_map(self._symbol_map)
        return self._streamer

    # ------------------------------------------------------------------
    # Error handling
    # ------------------------------------------------------------------

    @staticmethod
    def _on_error(failure) -> None:
        print(f"[CTraderClient] Error: {failure}")


    @classmethod
    def from_account_name(cls, account_name: str) -> "CTraderClient":
        """Build credentials for a specific named account from CTRADER_ACCOUNTS JSON env var."""
        accounts_json = os.getenv("CTRADER_ACCOUNTS", "{}")
        accounts = json.loads(accounts_json)

        if account_name not in accounts:
            raise ValueError(f"Account '{account_name}' not found in CTRADER_ACCOUNTS. Available: {list(accounts.keys())}")

        acc = accounts[account_name]
        host = EndPoints.PROTOBUF_LIVE_HOST if acc.get("live", False) else EndPoints.PROTOBUF_DEMO_HOST

        credentials = Credentials(
            client_id=acc["client_id"],
            client_secret=acc["client_secret"],
            access_token=acc["access_token"],
            account_id=int(acc["account_id"]),
            host=host,
            port=EndPoints.PROTOBUF_PORT,
        )
        return cls(credentials)

    @staticmethod
    def list_available_accounts() -> list[str]:
        """Returns all account nicknames available in CTRADER_ACCOUNTS — useful for populating a dropdown."""
        accounts_json = os.getenv("CTRADER_ACCOUNTS", "{}")
        accounts = json.loads(accounts_json)
        return list(accounts.keys())
