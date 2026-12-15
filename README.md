# NETM Chat: Real-Time Client-Server Messaging (CSEN 503)

One laptop runs the server. Phones on the same Wi-Fi use it from their browser; nothing is installed on them.

- **Protocols:** WebSocket + JSON, HTTP + Server-Sent Events (selectable at login), and line-delimited JSON over raw TCP (for scripts)
- **Features:** accounts with a persistent database, direct and group chat, offline catch-up, live server metrics
- **Design and performance:** see the design document (PDF) in this repository

## 1. Requirements (server laptop)
- Windows
- Python 3 and Git
- SQL Server (the project uses SQL Server Express)
- **ODBC Driver 18 for SQL Server**
- SQL Server Management Studio (SSMS), to create the database

## 2. Setup (once)
**Get the code and libraries** (PowerShell):
```
git clone https://github.com/YassinSuliman-code/Beginner-Messaging-App.git
cd Beginner-Messaging-App
pip install -r requirements.txt
```

**Create the database:** open `DB/TextingAppDB.sql` in SSMS, connect to your SQL Server and press **Execute**.

**Point the app at your SQL Server.** The default in `config.py` is one team laptop, so set your own server name (the one you connect to in SSMS) in the terminal that will run the app:
```
$env:TEXTING_DB_SERVER = "localhost\SQLEXPRESS"
```
The app signs in with your Windows account. `TEXTING_DB_DRIVER` and `TEXTING_DB_NAME` can be changed the same way.

**Allow phones through the firewall** (PowerShell **as Administrator**):
```
netsh advfirewall firewall add rule name="ChatServer" dir=in action=allow protocol=TCP localport=8000 remoteip=localsubnet
```

## 3. Run
```
python server.py
```
Keep this terminal open. Press `Ctrl+C` to stop the server.

| Page | Address | Purpose |
|---|---|---|
| Chat app | `http://localhost:8000/` | Use on the laptop |
| Health check | `http://localhost:8000/health` | Should show `"status": "running"` |
| Dashboard | `http://localhost:8000/dashboard` | Live connections and message rates |
| Raw metrics | `http://localhost:8000/metrics` | The same numbers as JSON |
| Network test | `http://<SERVER-IP>:8000/nettest` | Open on a phone to measure round-trip time |

## 4. Connect phones
1. Connect the laptop and phones to the same Wi-Fi.
2. On the laptop run `ipconfig` and note the **IPv4 Address** of the Wi-Fi adapter.
3. On each phone open `http://<SERVER-IP>:8000/`.

If a phone cannot load the page, check the firewall rule, or use a phone hotspot (some Wi-Fi networks block device-to-device traffic).

## 5. Use the app
- **Register:** enter a username (3 to 20 characters, no spaces) and a password (8 or more characters), choose a protocol, press **Register**.
- **Log in:** same fields, press **Log in**.
- **Direct message:** tap a user in **Chats**, type, press **Send**.
- **Group:** press **+ Group**, name it, tick the members, press **Create group**.
- **Offline:** messages sent while you are away appear when you log in again.
- **Compare protocols:** pick **A: WebSocket** or **B: HTTP + SSE** on the login screen. Users on different protocols can chat with each other.

## 6. Tests
With the server running, open a second terminal in the project folder:
```
python tests/loadtest.py latency --count 100
python tests/loadtest.py duplicate
python tests/loadtest.py reconnect --count 100
python tests/loadtest.py scale --n 10 --count 20
python tests/loadtest.py group --count 20
```
Add `--protocol sse` to test HTTP + SSE. To test a server on another machine, add `--url ws://<SERVER-IP>:8000/ws`. The tests create test accounts in the database.

**No SQL Server?** Run `python tests/standin_server.py` instead of `server.py`. It is the same server with an in-memory database, so all data is lost when it stops.

## 7. Project structure
```
server.py         entry point
config.py         database settings
core/             sessions, routing, sync, authentication, groups, metrics
protocols/        websocket.py, sse.py, tcp.py
DB/               database code and SQL schema
client/           mobile web page
tests/            load tests, stand-in server, TCP test client
```

## 8. Team contributions
- **Yassin Soliman:** server core, storage, acknowledgements, replay, registration and database
- **Mohammed Tarik:** message format, protocols, group chat (server)
- **Amro Khalid:** client interface and client reliability
- **Hussein Waleed:** network setup, metrics and dashboard, tests and experiments, documentation
