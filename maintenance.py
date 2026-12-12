"""SQLite maintenance commands for the energy history."""

from __future__ import annotations

import argparse
import os
import sqlite3
import sys
import tempfile
from contextlib import closing
from pathlib import Path


DATABASE_PATH = Path(os.getenv("DATABASE_PATH", str(Path(__file__).resolve().parent / "data" / "energy.db")))


def file_size(path: Path) -> int:
    try:
        return path.stat().st_size
    except FileNotFoundError:
        return 0


def sync_directory(path: Path) -> None:
    if os.name != "posix":
        return
    directory_fd = os.open(path, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
    try:
        os.fsync(directory_fd)
    finally:
        os.close(directory_fd)


def check_database(path: Path) -> int:
    if not path.is_file():
        raise FileNotFoundError(f"No existe el archivo SQLite: {path}")
    connection = sqlite3.connect(path, timeout=10)
    try:
        results = [row[0] for row in connection.execute("PRAGMA integrity_check")]
    finally:
        connection.close()
    if results == ["ok"]:
        print(f"SQLite íntegra ({path}): no se encontraron errores")
        return 0
    for result in results:
        print(f"Error de integridad SQLite: {result}", file=sys.stderr)
    return 1


def backup_database(source_path: Path, destination_path: Path) -> int:
    if not source_path.is_file():
        raise FileNotFoundError(f"No existe el archivo SQLite: {source_path}")
    if source_path.resolve() == destination_path.resolve():
        raise ValueError("El destino de la copia debe ser distinto del archivo original")
    destination_path.parent.mkdir(parents=True, exist_ok=True)
    sidecars = [Path(f"{destination_path}{suffix}") for suffix in ("-wal", "-shm", "-journal")]
    if destination_path.exists() or any(sidecar.exists() for sidecar in sidecars):
        raise FileExistsError(f"El destino o uno de sus archivos auxiliares ya existe: {destination_path}")

    temp_fd, temp_name = tempfile.mkstemp(
        prefix=".sqlite-backup-", suffix=".partial", dir=destination_path.parent
    )
    os.close(temp_fd)
    temporary_path = Path(temp_name)
    temporary_sidecars = [Path(f"{temporary_path}{suffix}") for suffix in ("-wal", "-shm", "-journal")]
    last_progress = -10

    def report_progress(_status: int, remaining: int, total: int) -> None:
        nonlocal last_progress
        percent = 99 if total == 0 else min(99, (total - remaining) * 100 // total)
        if percent >= last_progress + 10:
            print(f"Copia SQLite: {percent}%", flush=True)
            last_progress = percent

    try:
        with closing(sqlite3.connect(source_path, timeout=30)) as source:
            with closing(sqlite3.connect(temporary_path, timeout=30)) as target:
                source.backup(target, pages=1000, progress=report_progress, sleep=0.25)
        if os.name == "nt":
            os.rename(temporary_path, destination_path)
        else:
            os.link(temporary_path, destination_path)
        try:
            sync_directory(destination_path.parent)
        except OSError as error:
            print(f"Mantenimiento SQLite: no se pudo sincronizar la carpeta del backup ({error})", file=sys.stderr)
    except BaseException:
        for path in [temporary_path, *temporary_sidecars]:
            path.unlink(missing_ok=True)
        raise
    try:
        temporary_path.unlink(missing_ok=True)
    except OSError as error:
        print(f"Mantenimiento SQLite: no se pudo quitar el temporal {temporary_path} ({error})", file=sys.stderr)

    print("Copia SQLite: 100%", flush=True)
    print(f"Copia SQLite guardada en {destination_path} ({file_size(destination_path) / 1_048_576:.1f} MiB)")
    return 0


def compact_database(path: Path) -> int:
    if not path.is_file():
        raise FileNotFoundError(f"No existe el archivo SQLite: {path}")
    wal_path = Path(f"{path}-wal")
    database_size_before = path.stat().st_size
    wal_size_before = file_size(wal_path)
    total_size_before = database_size_before + wal_size_before
    connection = sqlite3.connect(path, timeout=5)
    try:
        checkpoint = connection.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
        if checkpoint and checkpoint[0]:
            raise RuntimeError("SQLite sigue ocupado; detén todos los servicios que usen la base")
        connection.execute("VACUUM")
        checkpoint = connection.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
        if checkpoint and checkpoint[0]:
            raise RuntimeError("No se pudo truncar el WAL; detén todos los servicios que usen la base")
    finally:
        connection.close()
    database_size_after = path.stat().st_size
    wal_size_after = file_size(wal_path)
    total_size_after = database_size_after + wal_size_after
    print(
        f"SQLite compactada: base {database_size_before / 1_048_576:.1f} → {database_size_after / 1_048_576:.1f} MiB; "
        f"WAL {wal_size_before / 1_048_576:.1f} → {wal_size_after / 1_048_576:.1f} MiB; "
        f"total liberado {(total_size_before - total_size_after) / 1_048_576:.1f} MiB"
    )
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="Mantenimiento del histórico energético en SQLite")
    commands = parser.add_subparsers(dest="action", required=True)
    check_parser = commands.add_parser("check", help="comprueba la integridad de una base")
    check_parser.add_argument("database", nargs="?", type=Path, default=DATABASE_PATH, help="base a comprobar")
    commands.add_parser("vacuum", help="compacta la base y recupera páginas libres")
    backup_parser = commands.add_parser("backup", help="crea una copia SQLite sin sobrescribir archivos")
    backup_parser.add_argument("destination", type=Path, help="ruta nueva para la copia SQLite")
    args = parser.parse_args()
    try:
        if args.action == "check":
            return check_database(args.database)
        if args.action == "vacuum":
            return compact_database(DATABASE_PATH)
        if args.action == "backup":
            return backup_database(DATABASE_PATH, args.destination)
    except (OSError, sqlite3.Error, RuntimeError, ValueError) as error:
        print(f"Mantenimiento SQLite: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
