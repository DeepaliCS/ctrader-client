from datetime import datetime, timezone
from unittest.mock import MagicMock, patch
import pytest

from ctrader.models import Credentials, SpotPrice, Trade, Trendbar, AccountInfo
from ctrader.auth import CTraderAuth
from ctrader.streaming import SpotStreamer


# ------------------------------------------------------------------
# models
# ------------------------------------------------------------------

class TestSpotPrice:
    def test_spread(self):
        spot = SpotPrice(
            symbol_id=1,
            symbol_name="XAUUSD",
            bid=1900.00,
            ask=1900.30,
            timestamp=datetime.now(timezone.utc),
        )
        assert spot.spread == 0.3

    def test_spread_five_decimal(self):
        spot = SpotPrice(
            symbol_id=2,
            symbol_name="EURUSD",
            bid=1.08500,
            ask=1.08512,
            timestamp=datetime.now(timezone.utc),
        )
        assert spot.spread == 0.00012


class TestTrade:
    def setup_method(self):
        self.trade = Trade(
            position_id=123,
            symbol_id=1,
            symbol_name="XAUUSD",
            direction="BUY",
            volume=0.1,
            entry_price=1900.00,
            close_price=1920.00,
            profit=20.00,
            commission=0.50,
            swap=0.10,
            open_time=datetime(2024, 1, 1, 9, 0, tzinfo=timezone.utc),
            close_time=datetime(2024, 1, 1, 10, 30, tzinfo=timezone.utc),
        )

    def test_net_profit(self):
        assert self.trade.net_profit == 19.40

    def test_duration_minutes(self):
        assert self.trade.duration_minutes == 90.0

    def test_direction(self):
        assert self.trade.direction == "BUY"


class TestAccountInfo:
    def test_account_info_fields(self):
        info = AccountInfo(
            account_id=12345678,
            broker_name="ICMarkets",
            currency="USD",
            balance=10000.00,
            equity=10000.00,
            leverage=100,
            is_live=False,
        )
        assert info.account_id == 12345678
        assert info.is_live is False
        assert info.leverage == 100


# ------------------------------------------------------------------
# auth
# ------------------------------------------------------------------

class TestCTraderAuth:
    def test_missing_credentials_raises(self):
        with pytest.raises(ValueError, match="client_id and client_secret required"):
            CTraderAuth(client_id=None, client_secret=None)

    def test_auth_url_contains_client_id(self):
        auth = CTraderAuth(
            client_id="test_client_id",
            client_secret="test_secret",
            redirect_uri="http://localhost",
        )
        url = auth.get_auth_url()
        assert "test_client_id" in url
        assert "response_type=code" in url
        assert "scope=trading" in url

    def test_auth_url_format(self):
        auth = CTraderAuth(
            client_id="abc123",
            client_secret="secret",
            redirect_uri="http://localhost",
        )
        url = auth.get_auth_url()
        assert url.startswith("https://connect.spotware.com/apps/auth")

    @patch("ctrader.auth.requests.post")
    def test_exchange_code(self, mock_post):
        mock_post.return_value.json.return_value = {
            "access_token": "test_token",
            "refresh_token": "test_refresh",
            "token_type": "Bearer",
            "expires_in": 2592000,
        }
        mock_post.return_value.raise_for_status = MagicMock()

        auth = CTraderAuth(
            client_id="abc123",
            client_secret="secret",
            redirect_uri="http://localhost",
        )
        result = auth.exchange_code("auth_code_123")
        assert result["access_token"] == "test_token"
        assert result["token_type"] == "Bearer"

    @patch("ctrader.auth.requests.post")
    def test_refresh_token(self, mock_post):
        mock_post.return_value.json.return_value = {
            "access_token": "new_token",
            "refresh_token": "new_refresh",
            "token_type": "Bearer",
            "expires_in": 2592000,
        }
        mock_post.return_value.raise_for_status = MagicMock()

        auth = CTraderAuth(
            client_id="abc123",
            client_secret="secret",
        )
        result = auth.refresh_token("old_refresh_token")
        assert result["access_token"] == "new_token"


# ------------------------------------------------------------------
# streaming
# ------------------------------------------------------------------

class TestSpotStreamer:
    def setup_method(self):
        self.mock_client = MagicMock()
        self.mock_client.send.return_value = MagicMock()
        self.mock_client.send.return_value.addErrback = MagicMock()
        self.streamer = SpotStreamer(client=self.mock_client, account_id=12345678)

    def test_set_symbol_map(self):
        self.streamer.set_symbol_map({1: "XAUUSD", 2: "EURUSD"})
        assert self.streamer._symbol_map[1] == "XAUUSD"

    def test_subscribe_sends_request(self):
        self.streamer.subscribe([1, 2], on_price=MagicMock())
        self.mock_client.send.assert_called_once()
        assert self.streamer.subscribed_symbols == [1, 2]

    def test_unsubscribe_removes_symbols(self):
        self.streamer.subscribe([1, 2, 3], on_price=MagicMock())
        self.mock_client.send.reset_mock()
        self.mock_client.send.return_value.addErrback = MagicMock()
        self.streamer.unsubscribe([2])
        assert 2 not in self.streamer.subscribed_symbols
        assert 1 in self.streamer.subscribed_symbols

    def test_symbol_map_defaults_to_id_string(self):
        self.streamer.set_symbol_map({})
        assert self.streamer._symbol_map.get(99, "99") == "99"


# ------------------------------------------------------------------
# credentials
# ------------------------------------------------------------------

class TestCredentials:
    def test_credentials_fields(self):
        from ctrader_open_api import EndPoints
        creds = Credentials(
            client_id="abc",
            client_secret="secret",
            access_token="token",
            account_id=12345678,
            host=EndPoints.PROTOBUF_DEMO_HOST,
            port=EndPoints.PROTOBUF_PORT,
        )
        assert creds.client_id == "abc"
        assert creds.account_id == 12345678