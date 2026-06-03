from datetime import datetime, timezone
from typing import Callable, Optional

from ctrader_open_api import Client, Protobuf
from ctrader_open_api.messages.OpenApiMessages_pb2 import (
    ProtoOASubscribeSpotsReq,
    ProtoOAUnsubscribeSpotsReq,
)
from ctrader_open_api.messages.OpenApiModelMessages_pb2 import ProtoOAPayloadType

from ctrader.models import SpotPrice


class SpotStreamer:
    """
    Subscribes to real-time spot prices for one or more symbols
    via ProtoOASubscribeSpotsReq.

    Usage:
        streamer = SpotStreamer(client, account_id=12345678)
        streamer.subscribe([1, 2], on_price=my_callback)
    """

    def __init__(self, client: Client, account_id: int):
        self.client = client
        self.account_id = account_id
        self._subscribed_symbol_ids: list[int] = []
        self._symbol_map: dict[int, str] = {}  # symbol_id → symbol_name
        self._on_price: Optional[Callable[[SpotPrice], None]] = None

    def set_symbol_map(self, symbol_map: dict[int, str]) -> None:
        """Map symbol IDs to human-readable names e.g. {1: 'XAUUSD', 2: 'EURUSD'}."""
        self._symbol_map = symbol_map

    def subscribe(
        self,
        symbol_ids: list[int],
        on_price: Callable[[SpotPrice], None],
    ) -> None:
        """
        Subscribe to spot prices for a list of symbol IDs.
        on_price is called each time a new spot arrives.
        """
        self._on_price = on_price
        self._subscribed_symbol_ids = symbol_ids

        request = ProtoOASubscribeSpotsReq()
        request.ctidTraderAccountId = self.account_id
        request.symbolId.extend(symbol_ids)

        deferred = self.client.send(request)
        deferred.addErrback(self._on_error)

    def unsubscribe(self, symbol_ids: list[int]) -> None:
        """Unsubscribe from spot prices for a list of symbol IDs."""
        request = ProtoOAUnsubscribeSpotsReq()
        request.ctidTraderAccountId = self.account_id
        request.symbolId.extend(symbol_ids)

        deferred = self.client.send(request)
        deferred.addErrback(self._on_error)
        self._subscribed_symbol_ids = [
            s for s in self._subscribed_symbol_ids if s not in symbol_ids
        ]

    def handle_message(self, message) -> None:
        """
        Called from the main client message handler.
        Routes spot price messages to the on_price callback.
        """
        payload_type = message.payloadType

        if payload_type == ProtoOAPayloadType.PROTO_OA_SPOT_EVENT:
            extracted = Protobuf.extract(message)
            symbol_id = extracted.symbolId
            
            # bid/ask arrive as integer pips — divide by 100000 for 5dp price
            bid = extracted.bid / 100000 if extracted.HasField("bid") else None
            ask = extracted.ask / 100000 if extracted.HasField("ask") else None

            if bid is None or ask is None:
                return

            spot = SpotPrice(
                symbol_id=symbol_id,
                symbol_name=self._symbol_map.get(symbol_id, str(symbol_id)),
                bid=bid,
                ask=ask,
                timestamp=datetime.now(timezone.utc),
            )

            if self._on_price:
                self._on_price(spot)

    @property
    def subscribed_symbols(self) -> list[int]:
        return self._subscribed_symbol_ids

    @staticmethod
    def _on_error(failure) -> None:
        print(f"[SpotStreamer] Error: {failure}")