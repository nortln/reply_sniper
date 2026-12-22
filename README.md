# Predwit Automated Reply-Guy Sniper (X / Twitter)

Automatically monitors target football/NBA tipsters and live booking-code posts on X (via official X API v2), audits every detected booking code through Predwit's **Slip Roast & Trap Game Finder** (`/api/slip-roast/`) + **Bet Code Converter**, and replies with a helpful Trap Game warning + link to `predwit.com/slip-analyzer`.

## Setup
1. Copy `.env.example` to `.env` and add your X API v2 keys (`developer.x.com`) plus comma-separated `TARGET_X_HANDLES`.
2. Install dependencies:
   ```powershell
   cd reply_sniper
   pip install -r requirements.txt
   ```
3. Test safely in Dry-Run mode (`DRY_RUN=true` in `.env`):
   ```powershell
   python sniper_engine.py
   ```
4. Once you're happy with the logged replies, set `DRY_RUN=false` in `.env` and run continuously (or schedule via Windows Task Scheduler / PM2 / systemd).
"# reply_sniper" 
