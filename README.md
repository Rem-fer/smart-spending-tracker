# Personal Spending Tracker

A personal finance dashboard that pulls transactions over Open Banking, categorises them with an LLM, and reports on balances and spending patterns.

🔗 **Live demo:** https://smart-spending-tracker-production.up.railway.app/

The deployed version runs against TrueLayer's **sandbox** with mock transaction data, so the dashboard can be opened by anyone without exposing real account information.

![Dashboard screenshot](Screenshot%202026-02-20%20at%2011.52.52.png)

---

## What it does

**Open Banking integration** — connects to TrueLayer, handles the OAuth exchange and token refresh, and pulls accounts, balances and transactions.

**LLM categorisation** — transactions are batched and sent to Claude for classification into 15 categories: Groceries, Transport, Utilities, Insurance, Shopping, Subscriptions, Entertainment, Banking, Income, Fees, Transfers, Housing, Cash Withdrawal and Savings. Results are written back to the database so each transaction is only ever categorised once.

**Balance history** — daily balance snapshots per account, so trends survive the fact that the bank API only ever returns the current figure.

**Spending insights** — a generated summary of patterns and trends across the categorised data.

**Cost tracking** — LLM token usage and spend are recorded per run, so the categorisation cost is visible rather than assumed.

---

## Tech stack

Python · Streamlit · SQLite · Plotly · Pandas · TrueLayer API · Anthropic Claude (via LiteLLM)

## Architecture

| Layer | Implementation |
|---|---|
| Interface | Streamlit, with Plotly charts |
| Data | SQLite, written through a small query/operations layer |
| Ingestion | TrueLayer Open Banking API (`auth.py`, `api.py`, `account_data.py`) |
| Enrichment | Batched LLM categorisation (`llm.py`) |
| Deployment | Railway, via `nixpacks.toml` |

---

## Running it locally

```bash
git clone https://github.com/Rem-fer/smart-spending-tracker.git
cd smart-spending-tracker
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
```

Create a `.env` file with your own credentials:

```
TL_CLIENT_ID=your_truelayer_client_id
TL_CLIENT_SECRET=your_truelayer_client_secret
ANTHROPIC_API_KEY=your_anthropic_key
```

Authorise a sandbox account and store the tokens, then start the dashboard:

```bash
python get_auth_token.py
streamlit run dashboard.py
```

---

## Notes

This is the sandbox version. The same pattern — Open Banking into a database, LLM enrichment on top, dashboard over the result — runs against live accounts in a private repository, with PostgreSQL in place of SQLite and n8n handling the scheduling.

Built by Remy Fernando.
