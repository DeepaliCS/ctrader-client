import os
import requests
from urllib.parse import urlencode
from dotenv import load_dotenv

load_dotenv()


class CTraderAuth:
    """
    Handles OAuth2 token flow for cTrader Open API.

    Flow:
        1. Build authorisation URL → user visits in browser
        2. User grants access → redirected back with ?code=
        3. Exchange code for access token
        4. Use access token in ProtoOAAccountAuthReq
    """

    AUTH_URL = "https://connect.spotware.com/apps/auth"
    TOKEN_URL = "https://connect.spotware.com/apps/token"

    def __init__(
        self,
        client_id: str | None = None,
        client_secret: str | None = None,
        redirect_uri: str | None = None,
    ):
        self.client_id = client_id or os.getenv("CTRADER_CLIENT_ID")
        self.client_secret = client_secret or os.getenv("CTRADER_CLIENT_SECRET")
        self.redirect_uri = redirect_uri or os.getenv("CTRADER_REDIRECT_URI", "http://localhost")

        if not self.client_id or not self.client_secret:
            raise ValueError(
                "client_id and client_secret required. "
                "Set CTRADER_CLIENT_ID and CTRADER_CLIENT_SECRET in .env"
            )

    def get_auth_url(self) -> str:
        """Step 1 — build the URL the user visits to grant access."""
        params = {
            "client_id": self.client_id,
            "redirect_uri": self.redirect_uri,
            "response_type": "code",
            "scope": "trading",
        }
        return f"{self.AUTH_URL}?{urlencode(params)}"

    def exchange_code(self, code: str) -> dict:
        """
        Step 2 — exchange authorisation code for access + refresh tokens.

        Returns:
            {
                "access_token": "...",
                "refresh_token": "...",
                "token_type": "Bearer",
                "expires_in": 2592000
            }
        """
        response = requests.post(
            self.TOKEN_URL,
            data={
                "grant_type": "authorization_code",
                "code": code,
                "redirect_uri": self.redirect_uri,
                "client_id": self.client_id,
                "client_secret": self.client_secret,
            },
        )
        response.raise_for_status()
        return response.json()

    def refresh_token(self, refresh_token: str) -> dict:
        """Exchange a refresh token for a new access token."""
        response = requests.post(
            self.TOKEN_URL,
            data={
                "grant_type": "refresh_token",
                "refresh_token": refresh_token,
                "client_id": self.client_id,
                "client_secret": self.client_secret,
            },
        )
        response.raise_for_status()
        return response.json()

    @staticmethod
    def from_env() -> "CTraderAuth":
        """Convenience constructor — reads all config from .env."""
        return CTraderAuth()