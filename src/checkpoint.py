"""Checkpoint ke Google Drive: cadangkan tiap tahap yang selesai, pulihkan saat sesi Colab baru.

Prinsip keamanan data:
  * Salinan ditulis ke folder '.partial' lalu di-rename; penanda '_BACKUP_COMPLETE' ditulis TERAKHIR.
    Salinan yang terputus di tengah jalan tidak pernah dianggap valid (tidak dipulihkan).
  * Pemulihan juga lewat '.partial' lokal lalu rename, sehingga folder lokal setengah jadi
    (mis. sudah ada _SUCCESS tetapi file data belum lengkap) tidak pernah dibaca Spark.
  * 'results' (CSV/PNG kecil) disinkronkan tanpa menimpa file lokal yang sudah ada saat pemulihan.
"""
from __future__ import annotations

import shutil
from pathlib import Path

from src import config

MARKER = "_BACKUP_COMPLETE"
DEFAULT_KEYS = ("staging_clean", "parquet")  # ~beberapa GB; CSV (>10 GB) sengaja tidak dicadangkan


def mount_drive(mount_point: str = "/content/drive") -> bool:
    """Mount Google Drive di Colab. Mengembalikan True bila Drive tersedia."""
    try:
        from google.colab import drive
    except ImportError:
        return False
    if not Path(mount_point, "MyDrive").exists():
        drive.mount(mount_point)
    return Path(mount_point, "MyDrive").exists()


def _complete_local(key: str, path: Path) -> bool:
    if key == "raw":
        f = path / "2019-Nov.csv"
        return f.exists() and f.stat().st_size >= config.MIN_RAW_BYTES
    return (path / "_SUCCESS").exists() or (path / "_delta_log").exists()


class DriveCheckpoint:
    """keys: dataset yang ikut dicadangkan - 'staging_clean', 'parquet', 'delta', 'parquet_by_date', 'raw'.
    overwrite=True: paksa salin ulang (pakai saat ETL dijalankan ulang dengan force=True)."""

    def __init__(self, drive_dir: str | Path, keys: tuple = DEFAULT_KEYS, paths: dict | None = None,
                 overwrite: bool = False):
        self.drive_dir = Path(drive_dir)
        self.keys = tuple(keys)
        self.paths = paths or config.PATHS
        self.overwrite = overwrite
        self.drive_dir.mkdir(parents=True, exist_ok=True)

    # ---- lokasi -------------------------------------------------------------
    def local(self, key: str) -> Path:
        if key == "results":
            return Path(config.RESULTS_DIR)
        if key == "raw":
            return Path(config.RAW_DIR)
        return Path(self.paths[key])

    def remote(self, key: str) -> Path:
        return self.drive_dir / self.local(key).name

    def _remote_valid(self, key: str) -> Path | None:
        r = self.remote(key)
        if (r / MARKER).exists():
            return r
        p = r.with_name(r.name + ".partial")  # kasus terputus tepat saat rename
        if (p / MARKER).exists():
            return p
        return None

    # ---- cadangkan ----------------------------------------------------------
    def backup(self, key: str) -> bool:
        if key == "results":
            return self._sync_results_up()
        if key not in self.keys:
            return False
        src = self.local(key)
        if not src.exists() or not _complete_local(key, src):
            return False
        dst = self.remote(key)
        if self._remote_valid(key) and not self.overwrite:
            return False  # sudah ada cadangan lengkap
        tmp = dst.with_name(dst.name + ".partial")
        if tmp.exists():
            shutil.rmtree(tmp)
        print(f"[Drive] mencadangkan '{key}' ({src}) ... ", end="", flush=True)
        shutil.copytree(src, tmp)
        (tmp / MARKER).write_text("ok")          # penanda ditulis terakhir
        if dst.exists():
            shutil.rmtree(dst)
        shutil.move(str(tmp), str(dst))
        print("selesai")
        return True

    def _sync_results_up(self) -> bool:
        src = self.local("results")
        if not src.exists():
            return False
        shutil.copytree(src, self.remote("results"), dirs_exist_ok=True)
        return True

    def on_done(self, key: str) -> None:
        """Dipanggil oleh run_etl setiap satu tahap selesai: kirim hasil tahap itu + results ke Drive."""
        self.backup("results")
        self.backup(key)

    # ---- pulihkan -----------------------------------------------------------
    def restore(self, key: str) -> bool:
        if key == "results":
            return self._sync_results_down()
        if key not in self.keys:
            return False
        dst = self.local(key)
        if dst.exists() and _complete_local(key, dst):
            return False
        src = self._remote_valid(key)
        if src is None:
            return False
        tmp = dst.with_name(dst.name + ".partial")
        if tmp.exists():
            shutil.rmtree(tmp)
        tmp.parent.mkdir(parents=True, exist_ok=True)
        print(f"[Drive] memulihkan '{key}' -> {dst} ... ", end="", flush=True)
        shutil.copytree(src, tmp)
        (tmp / MARKER).unlink(missing_ok=True)
        if dst.exists():
            shutil.rmtree(dst)  # sisa lokal yang tidak lengkap
        shutil.move(str(tmp), str(dst))
        print("selesai")
        return True

    def _sync_results_down(self) -> bool:
        src = self.remote("results")
        if not src.exists():
            return False
        n = 0
        for f in src.rglob("*"):
            if f.is_file():
                target = self.local("results") / f.relative_to(src)
                if not target.exists():
                    target.parent.mkdir(parents=True, exist_ok=True)
                    shutil.copy2(f, target)
                    n += 1
        if n:
            print(f"[Drive] results dipulihkan: {n} file")
        return n > 0

    def restore_all(self) -> list[str]:
        restored = [k for k in ("results", *self.keys) if self.restore(k)]
        print("Dipulihkan dari Drive:", restored or "tidak ada (mulai dari awal)")
        return restored

    # ---- status -------------------------------------------------------------
    def status(self) -> None:
        print(f"{'item':<18}{'lokal':<10}{'Drive':<10}")
        for k in ("results", *self.keys):
            loc = self.local(k)
            has_local = loc.exists() if k == "results" else (loc.exists() and _complete_local(k, loc))
            has_remote = self.remote(k).exists() if k == "results" else self._remote_valid(k) is not None
            print(f"{k:<18}{'ADA' if has_local else '-':<10}{'ADA' if has_remote else '-':<10}")
