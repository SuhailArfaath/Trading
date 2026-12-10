"""BullBot - the trading assistant behind the floating chat.

The chat UI in `Trading.html` posts a question here; this module answers it
with GitHub Copilot, using the **VS Code login the user already has**. There is
no API key to configure and nothing to paste in: the OAuth token is read from
the same credential store VS Code's GitHub sign-in writes to.

How the login is found, in order:

1. `GITHUB_TOKEN` / `GH_TOKEN` in the environment (CI, or a user who prefers it).
2. `git credential fill` for `https://github.com` - this is the store VS Code's
   GitHub Authentication provider populates, so it is the normal path on a
   developer machine.
3. `~/.copilot/` config, if a token was written there.

The token is then exchanged for a Copilot session token and used against
`api.githubcopilot.com`. Nothing is cached to disk: the token lives in memory
for the life of the process and is refreshed when it nears expiry.

If Copilot is unavailable (no login, no subscription, quota exhausted) the
agent degrades to a local, offline answer built from the app's own data, so the
chat never just fails silently.
"""
from __future__ import annotations

import json
import os
import subprocess
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path

# ---------------------------------------------------------------- constants
COPILOT_API = "https://api.githubcopilot.com"
COPILOT_TOKEN_URL = "https://api.github.com/copilot_internal/v2/token"
# Copilot requires an integration id; `vscode-chat` is the one the VS Code
# extension uses, and it is what makes the endpoint accept an editor token.
INTEGRATION_ID = "vscode-chat"
EDITOR_VERSION = "vscode/1.104.0"
PLUGIN_VERSION = "copilot-chat/0.30.0"
USER_AGENT = "GitHubCopilotChat/0.30.0"

# The model the chat asks for. `gpt-4o` is the one every Copilot seat has.
DEFAULT_MODEL = "gpt-4o"
# A short, bounded system prompt: the bot is a trading assistant, not a
# general-purpose one, and the UI renders plain text.
SYSTEM_PROMPT = (
    "You are BullBot, the assistant built into a trading dashboard. "
    "Answer concisely and concretely. When the user asks about a ticker, "
    "indicator, or the app's own screens, be specific and practical. "
    "Use short paragraphs or tight bullet lists; never use markdown tables. "
    "If you are unsure, say so rather than inventing numbers."
)

_TOKEN_LOCK = threading.Lock()
_CACHED: dict = {"token": None, "expires_at": 0.0, "login": None, "error": None}


# ---------------------------------------------------------------- the login
def _token_from_env() -> str | None:
    for name in ("GITHUB_TOKEN", "GH_TOKEN"):
        value = os.environ.get(name)
        if value:
            return value.strip()
    return None


def _token_from_git() -> str | None:
    """The GitHub OAuth token VS Code's sign-in stored in the git credential helper.

    `git credential fill` is the supported way to read it: it asks the
    configured helper (on Windows, the VS Code / GCM store) for the credential
    without ever printing it to a log.
    """
    try:
        out = subprocess.run(
            ["git", "credential", "fill"],
            input="protocol=https\nhost=github.com\n\n",
            capture_output=True, text=True, timeout=15,
            # Never let a helper prompt: this runs inside a web request.
            env={**os.environ, "GIT_TERMINAL_PROMPT": "0"},
        )
    except (OSError, subprocess.SubprocessError):
        return None
    if out.returncode != 0:
        return None
    for line in out.stdout.splitlines():
        if line.startswith("password="):
            value = line[len("password="):].strip()
            return value or None
    return None


def _token_from_copilot_config() -> str | None:
    """A token written into ~/.copilot, if the user put one there."""
    path = Path.home() / ".copilot" / "config.json"
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    if isinstance(payload, dict):
        for key in ("github_token", "token", "oauth_token"):
            value = payload.get(key)
            if isinstance(value, str) and value:
                return value
    return None


def github_token() -> str | None:
    """The user's GitHub token, from whichever source is available."""
    return (_token_from_env()
            or _token_from_git()
            or _token_from_copilot_config())


# ------------------------------------------------------- the Copilot session
def _request(url: str, token: str, *, method: str = "GET",
             body: dict | None = None, timeout: float = 60.0) -> tuple[int, str]:
    """One HTTPS call to the Copilot API, returning (status, body text)."""
    data = json.dumps(body).encode() if body is not None else None
    request = urllib.request.Request(
        url, data=data, method=method,
        headers={
            "Authorization": "Bearer " + token,
            "Copilot-Integration-Id": INTEGRATION_ID,
            "Editor-Version": EDITOR_VERSION,
            "Editor-Plugin-Version": PLUGIN_VERSION,
            "User-Agent": USER_AGENT,
            "Content-Type": "application/json",
            "Accept": "application/json",
        },
    )
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            return response.status, response.read().decode("utf-8", "replace")
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read().decode("utf-8", "replace")
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        return 0, f"{type(exc).__name__}: {exc}"


def _exchange(gh_token: str) -> tuple[str | None, str | None]:
    """Trade the GitHub token for a Copilot session token.

    Returns (token, error). The Copilot API accepts the GitHub token directly
    for most seats, so a failed exchange is not fatal - the caller falls back
    to using the GitHub token itself.
    """
    status, text = _request(
        COPILOT_TOKEN_URL, gh_token, timeout=25.0,
    )
    if status == 200:
        try:
            payload = json.loads(text)
        except ValueError:
            payload = {}
        token = payload.get("token")
        if isinstance(token, str) and token:
            expires = payload.get("expires_at")
            try:
                expires_at = float(expires)
            except (TypeError, ValueError):
                expires_at = time.time() + 1500
            return token, None
    return None, f"token exchange returned HTTP {status}"


def session_token(force: bool = False) -> tuple[str | None, str | None]:
    """A usable Copilot token, cached in memory until it nears expiry."""
    with _TOKEN_LOCK:
        now = time.time()
        if not force and _CACHED["token"] and _CACHED["expires_at"] > now + 60:
            return _CACHED["token"], None

        gh = github_token()
        if not gh:
            _CACHED.update(token=None, expires_at=0.0, error="no GitHub login found")
            return None, _CACHED["error"]

        token, error = _exchange(gh)
        if token is None:
            # Most seats accept the GitHub token directly; try it before
            # giving up, so a blocked exchange endpoint is not fatal.
            token = gh
        _CACHED.update(token=token, expires_at=now + 1500, error=error)
        return token, None


def whoami() -> dict:
    """The signed-in GitHub user, for the chat header."""
    with _TOKEN_LOCK:
        if _CACHED["login"]:
            return {"login": _CACHED["login"], "source": "cache"}
    gh = github_token()
    if not gh:
        return {"login": None, "source": None}
    request = urllib.request.Request(
        "https://api.github.com/user",
        headers={"Authorization": "Bearer " + gh,
                 "Accept": "application/vnd.github+json",
                 "User-Agent": "BullBot"},
    )
    try:
        with urllib.request.urlopen(request, timeout=20) as response:
            payload = json.loads(response.read().decode("utf-8", "replace"))
    except (urllib.error.URLError, urllib.error.HTTPError, ValueError, OSError):
        return {"login": None, "source": "git-credential"}
    login = payload.get("login")
    with _TOKEN_LOCK:
        _CACHED["login"] = login
    return {"login": login, "source": "git-credential"}


# ---------------------------------------------------------------- the answer
def _offline_answer(question: str, context: dict | None) -> str:
    """A useful answer when Copilot cannot be reached.

    It is deliberately honest about being offline, then points at the app's own
    data so the reply is still actionable.
    """
    lines = [
        "I can't reach Copilot right now, so this is an offline reply.",
        "",
    ]
    if context:
        market = context.get("market") or "the current table"
        rows = context.get("rows")
        if rows is not None:
            lines.append(f"The {market} table currently holds {rows} rows.")
        symbol = context.get("symbol")
        if symbol:
            lines.append(f"You have {symbol} open in the chart.")
    lines += [
        "",
        "To restore full answers, make sure VS Code is signed in to GitHub "
        "(the Accounts icon, bottom-left) and that your Copilot seat is active. "
        "BullBot reads that same login - there is no key to paste in.",
    ]
    return "\n".join(lines)


def _extract_text(payload: dict) -> str:
    """The assistant text from a chat-completions response."""
    choices = payload.get("choices")
    if not isinstance(choices, list) or not choices:
        return ""
    message = choices[0].get("message") or {}
    content = message.get("content")
    if isinstance(content, str):
        return content.strip()
    # Some models return content as a list of parts.
    if isinstance(content, list):
        parts = [p.get("text", "") for p in content if isinstance(p, dict)]
        return "".join(parts).strip()
    return ""


def ask(question: str, history: list[dict] | None = None,
        context: dict | None = None) -> dict:
    """Answer one question. Returns {ok, answer, model, error, offline}."""
    question = (question or "").strip()
    if not question:
        return {"ok": False, "answer": "", "error": "Ask me something first."}

    token, error = session_token()
    if token is None:
        return {
            "ok": True,
            "answer": _offline_answer(question, context),
            "model": None,
            "offline": True,
            "error": error,
        }

    messages = [{"role": "system", "content": SYSTEM_PROMPT}]
    for turn in (history or [])[-8:]:
        role = turn.get("role")
        text = (turn.get("content") or "").strip()
        if role in ("user", "assistant") and text:
            messages.append({"role": role, "content": text})
    if context:
        # A compact snapshot of what the user is looking at, so answers can
        # refer to the actual table instead of asking which one they mean.
        bits = []
        if context.get("market"):
            bits.append("market: " + str(context["market"]))
        if context.get("symbol"):
            bits.append("open chart: " + str(context["symbol"]))
        if context.get("rows") is not None:
            bits.append("rows in table: " + str(context["rows"]))
        if bits:
            messages.append({
                "role": "system",
                "content": "Current app context - " + "; ".join(bits),
            })
    messages.append({"role": "user", "content": question})

    status, text = _request(
        COPILOT_API + "/chat/completions", token, method="POST",
        body={"model": DEFAULT_MODEL, "messages": messages,
              "max_tokens": 1200, "temperature": 0.3},
        timeout=90.0,
    )

    if status == 401:
        # The cached token went stale; refresh once and retry.
        token, _ = session_token(force=True)
        if token:
            status, text = _request(
                COPILOT_API + "/chat/completions", token, method="POST",
                body={"model": DEFAULT_MODEL, "messages": messages,
                      "max_tokens": 1200, "temperature": 0.3},
                timeout=90.0,
            )

    if status == 200:
        try:
            payload = json.loads(text)
        except ValueError:
            payload = {}
        answer = _extract_text(payload)
        if answer:
            return {"ok": True, "answer": answer, "model": DEFAULT_MODEL,
                    "offline": False}

    if status == 429:
        return {
            "ok": True,
            "answer": _offline_answer(question, context),
            "model": None,
            "offline": True,
            "error": "Copilot quota is exhausted for now.",
        }

    return {
        "ok": True,
        "answer": _offline_answer(question, context),
        "model": None,
        "offline": True,
        "error": f"Copilot returned HTTP {status}: {text[:200]}",
    }


def status() -> dict:
    """Whether the chat can reach Copilot, for the UI's connection dot."""
    token, error = session_token()
    user = whoami()
    return {
        "connected": token is not None,
        "login": user.get("login"),
        "model": DEFAULT_MODEL if token else None,
        "error": error,
    }
