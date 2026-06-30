import os
import json
from pathlib import Path
from dotenv import load_dotenv
from ctrader_open_api import Client, Protobuf, TcpProtocol, EndPoints
from ctrader_open_api.messages.OpenApiMessages_pb2 import (
    ProtoOAApplicationAuthReq,
    ProtoOAGetAccountListByAccessTokenReq,
)
from twisted.internet import reactor

THIS_DIR = Path(__file__).resolve().parent

load_dotenv(dotenv_path=THIS_DIR.parent / "trading-dashboard" / ".env")

CLIENT_ID = os.getenv("CTRADER_CLIENT_ID")
CLIENT_SECRET = os.getenv("CTRADER_CLIENT_SECRET")
ACCESS_TOKEN = os.getenv("CTRADER_ACCESS_TOKEN")

ACCOUNTS_FILE = THIS_DIR / "ctrader_accounts.json"

with open(ACCOUNTS_FILE) as f:
    raw = json.load(f)

# Filter out Pepperstone, keep everything else
accounts = [a for a in raw["data"] if a["brokerName"] != "pepperstoneuk"]

print("=== Config check ===")
print(f"CLIENT_ID:     {'set' if CLIENT_ID else 'MISSING'}")
print(f"ACCESS_TOKEN:  {'set' if ACCESS_TOKEN else 'MISSING'}")
print(f"Accounts file: {ACCOUNTS_FILE} ({len(raw['data'])} total, {len(accounts)} after excluding Pepperstone)")
print()

client = Client(EndPoints.PROTOBUF_LIVE_HOST, EndPoints.PROTOBUF_PORT, TcpProtocol)


def on_connected(connected_client):
    print("Step 1/2 - Authenticating application...")
    req = ProtoOAApplicationAuthReq()
    req.clientId = CLIENT_ID
    req.clientSecret = CLIENT_SECRET
    d = connected_client.send(req)
    d.addCallbacks(on_app_auth, on_error)
    d.addTimeout(15, reactor)


def on_app_auth(message):
    print("Step 1/2 - App authenticated")
    print("Step 2/2 - Verifying access token against cTrader API...")
    req = ProtoOAGetAccountListByAccessTokenReq()
    req.accessToken = ACCESS_TOKEN
    d = client.send(req)
    d.addCallbacks(on_account_list, on_error)
    d.addTimeout(15, reactor)


def on_account_list(message):
    extracted = Protobuf.extract(message)

    if hasattr(extracted, "errorCode") and extracted.errorCode:
        print(f"\nTOKEN INVALID: {extracted.errorCode} - {extracted.description}")
        print("Refresh your CTRADER_ACCESS_TOKEN before continuing.")
        reactor.stop()
        return

    print("\nToken is VALID\n")
    print("=== Accounts to use (Pepperstone excluded) ===")
    for a in accounts:
        kind = "LIVE" if a["live"] else "DEMO"
        print(f"  {a['accountId']:>9}  |  {kind:<4}  |  {a['depositCurrency']}  |  acct#{a['accountNumber']}  |  balance: {a['balance']/100:.2f}")

    reactor.stop()


def on_error(failure):
    print(f"\nConnection error: {failure}")
    reactor.stop()


client.setConnectedCallback(on_connected)
client.startService()
reactor.run()