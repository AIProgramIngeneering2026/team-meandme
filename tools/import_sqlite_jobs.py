"""Перенос сохранённых снимков Job из SQLite в мигрированную PostgreSQL."""

import argparse
from pathlib import Path

import sqlalchemy as sa
from sqlalchemy.exc import SQLAlchemyError

from meandme.storage import configured_engine, jobs, serialize_writes, sqlite_engine


def import_jobs(file: Path) -> tuple[int, int]:
    if not file.is_file():
        raise ValueError("Файл SQLite не найден")
    destination = configured_engine()
    source = sqlite_engine(str(file))
    added = skipped = 0
    try:
        if destination.dialect.name != "postgresql":
            raise ValueError("Для переноса задайте подключение PostgreSQL")
        with source.connect() as old, destination.begin() as new:
            serialize_writes(new)
            for record in old.execute(sa.select(jobs).order_by(jobs.c.id)).mappings():
                matches = new.execute(sa.select(jobs).where(
                    (jobs.c.id == record["id"]) | (jobs.c.idempotency_key == record["idempotency_key"])
                )).mappings().all()
                if not matches:
                    new.execute(jobs.insert().values(dict(record)))
                    added += 1
                elif len(matches) == 1 and dict(matches[0]) == dict(record):
                    skipped += 1
                else:
                    raise ValueError("Конфликт ID или ключа идемпотентности. Перенос отменён")
        return added, skipped
    finally:
        source.dispose()
        destination.dispose()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("sqlite_file", type=Path)
    args = parser.parse_args()
    try:
        added, skipped = import_jobs(args.sqlite_file)
    except ValueError as exc:
        parser.exit(1, f"{exc}\n")
    except SQLAlchemyError:
        parser.exit(1, "Ошибка чтения или записи. Проверьте подключения и миграции.\n")
    print(f"Перенесено: {added}, уже есть: {skipped}")


if __name__ == "__main__":
    main()
