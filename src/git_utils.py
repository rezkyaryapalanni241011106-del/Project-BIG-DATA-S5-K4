"""Commit & push hasil dari Colab tanpa menaruh token di notebook."""
from __future__ import annotations

import subprocess


def _run(cmd: list[str], cwd: str) -> str:
    r = subprocess.run(cmd, cwd=cwd, capture_output=True, text=True)
    # jangan pernah mencetak cmd/URL: remote bisa memuat token
    if r.returncode != 0:
        raise RuntimeError(f"git {cmd[1]} gagal:\n{(r.stderr or r.stdout).replace(_token_hint(cwd), '***')}")
    return r.stdout.strip()


def _token_hint(cwd: str) -> str:
    try:
        url = subprocess.run(["git", "remote", "get-url", "origin"], cwd=cwd, capture_output=True, text=True).stdout
        if "@" in url and "://" in url:
            return url.split("://")[1].split("@")[0]
    except Exception:
        pass
    return "\x00"


def commit_and_push(paths: list[str], message: str, branch: str, user_name: str, user_email: str,
                    repo_dir: str = "/content/repo") -> None:
    _run(["git", "config", "user.name", user_name], repo_dir)
    _run(["git", "config", "user.email", user_email], repo_dir)
    _run(["git", "checkout", "-B", branch], repo_dir)
    _run(["git", "add", *paths], repo_dir)
    status = _run(["git", "status", "--porcelain"], repo_dir)
    if not status:
        print("Tidak ada perubahan untuk di-commit.")
        return
    print(_run(["git", "commit", "-m", message], repo_dir))
    print(_run(["git", "push", "-u", "origin", branch], repo_dir) or f"Push ke origin/{branch} berhasil.")
