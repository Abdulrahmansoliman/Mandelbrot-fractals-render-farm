# Dashboard login

Both launchers require one shared username and password. Set them in the same
terminal where you start the server. No user database or registration is needed.

In PowerShell, enter the password privately rather than putting it in command history:

```powershell
$login = Get-Credential -Message "Choose the dashboard username and password"
$env:FARM_AUTH_USERNAME = $login.UserName
$env:FARM_AUTH_PASSWORD = $login.GetNetworkCredential().Password
.\.venv\Scripts\python.exe docker_main.py
```

Use `main.py` instead for local process mode. Use ASCII credentials, with no colon
in the username, and choose a long unique password. Nothing writes credentials to
project files. Environment variables last for this terminal session; deployment
should supply them through its secret configuration.

Open http://127.0.0.1:8081/ (Docker mode) or http://127.0.0.1:8080/ (local mode).
The browser asks for the same credentials, then includes them automatically for
the dashboard's requests. The page, static assets, API controls, docs, histories,
graphs and image downloads all require authentication. Invalid credentials return
401 before any control runs. Browser requests from other origins cannot change
the simulation. Browsers may remember Basic credentials until closed; there is no
custom logout button. Restart the launcher after changing credentials.

This uses [FastAPI HTTP Basic](https://fastapi.tiangolo.com/advanced/security/http-basic-auth/).
For deployment, serve the dashboard through HTTPS: Basic authentication does not
encrypt credentials. Keep coordinator ports private; this login protects the
dashboard server, not internal worker/Raft APIs. A reverse proxy must preserve the
public Host and correctly forward HTTPS scheme from a trusted proxy so same-origin
control requests work.

Tests can construct the dashboard app directly with neither variable set. That
leaves authentication disabled for isolated test apps. Both normal launchers
explicitly require credentials, and a partially configured login always fails.
