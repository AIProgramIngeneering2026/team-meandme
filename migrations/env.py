"""Подключение Alembic к хранилищу сервиса."""

from alembic import context

from meandme.storage import configured_engine, serialize_writes

engine = configured_engine()
try:
    with engine.begin() as connection:
        serialize_writes(connection)
        context.configure(connection=connection, transactional_ddl=True)
        with context.begin_transaction():
            context.run_migrations()
finally:
    engine.dispose()
