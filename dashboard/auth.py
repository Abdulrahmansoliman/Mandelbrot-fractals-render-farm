import os
import secrets

from fastapi import HTTPException
from fastapi.responses import JSONResponse
from fastapi.security import HTTPBasic


def read_credentials(required=False):
    username = os.environ.get("FARM_AUTH_USERNAME", "")
    password = os.environ.get("FARM_AUTH_PASSWORD", "")
    if not username and not password and not required:
        return None
    if not username or not password:
        raise ValueError("Set both FARM_AUTH_USERNAME and FARM_AUTH_PASSWORD before starting the dashboard. See docs/AUTH.md.")
    if ":" in username or not username.isascii() or not password.isascii():
        raise ValueError("Use ASCII credentials and no colon in FARM_AUTH_USERNAME.")
    return username, password


def install_auth(app, credentials):
    if credentials is None:
        return
    username, password = (value.encode("utf-8") for value in credentials)
    basic = HTTPBasic(auto_error=False)

    @app.middleware("http")
    async def authenticate(request, call_next):
        try:
            supplied = await basic(request)
        except HTTPException:
            supplied = None
        valid_username = secrets.compare_digest(
            supplied.username.encode("utf-8") if supplied else b"", username
        )
        valid_password = secrets.compare_digest(
            supplied.password.encode("utf-8") if supplied else b"", password
        )
        if not (valid_username and valid_password):
            return JSONResponse(
                {"detail": "Username and password required"},
                status_code=401,
                headers={"WWW-Authenticate": 'Basic realm="Render farm"', "Cache-Control": "no-store"},
            )
        if request.method not in ("GET", "HEAD", "OPTIONS"):
            origin = request.headers.get("origin")
            expected_origin = f"{request.url.scheme}://{request.url.netloc}"
            if (origin is not None and origin != expected_origin) or request.headers.get("sec-fetch-site") == "cross-site":
                return JSONResponse({"detail": "Cross-origin controls are not allowed"}, status_code=403)
        response = await call_next(request)
        response.headers["Cache-Control"] = "no-store"
        response.headers["X-Frame-Options"] = "DENY"
        return response
