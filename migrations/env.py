"""Alembic migration environment configured from pm_platform settings."""

from __future__ import annotations

from logging.config import fileConfig

from alembic import context
from sqlalchemy import engine_from_config, pool

from pm_platform.config import get_settings
from pm_platform.storage.db import metadata

config = context.config

if config.config_file_name is not None:
    fileConfig(config.config_file_name)

target_metadata = metadata
# Dagster (dagster-postgres) uses the default alembic_version table in the same database,
# so application migrations use a separate version table.
VERSION_TABLE = "pm_alembic_version"

# Unless a caller supplies a custom URL via use_config_url,
# load the connection URL from environment configuration (.env / pydantic-settings).
if not config.attributes.get("use_config_url", False):
    config.set_main_option("sqlalchemy.url", get_settings().postgres_dsn)


def run_migrations_offline() -> None:
    """Run migrations in 'offline' mode without a live database connection."""
    url = config.get_main_option("sqlalchemy.url")
    context.configure(
        url=url,
        target_metadata=target_metadata,
        version_table=VERSION_TABLE,
        literal_binds=True,
        dialect_opts={"paramstyle": "named"},
    )

    with context.begin_transaction():
        context.run_migrations()


def run_migrations_online() -> None:
    """Run migrations in 'online' mode using an existing connection or new engine."""
    connectable = config.attributes.get("connection", None)

    if connectable is None:
        section = config.get_section(config.config_ini_section, {})
        engine = engine_from_config(
            section,
            prefix="sqlalchemy.",
            poolclass=pool.NullPool,
        )
        with engine.connect() as connection:
            context.configure(
                connection=connection,
                target_metadata=target_metadata,
                version_table=VERSION_TABLE,
            )
            with context.begin_transaction():
                context.run_migrations()
    else:
        context.configure(
            connection=connectable,
            target_metadata=target_metadata,
            version_table=VERSION_TABLE,
        )
        with context.begin_transaction():
            context.run_migrations()


if context.is_offline_mode():
    run_migrations_offline()
else:
    run_migrations_online()
