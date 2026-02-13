import os
import yaml
import pandas as pd
from sqlalchemy import create_engine, MetaData, Table, func
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.pool import QueuePool
import sqlalchemy.exc
from tenacity import retry, stop_after_attempt, wait_exponential, retry_if_exception_type

# -------------------------------------------------
# Canonical Unique Constraints
# -------------------------------------------------
TABLE_UNIQUE_CONSTRAINTS = {
    "ohlcv": ["exchange", "symbol", "timeframe", "timestamp"],
    "missing_chunks_live": ["exchange", "symbol", "timeframe", "gap_start", "gap_end"],
    "missing_chunks_historical": ["exchange", "symbol", "timeframe", "gap_start", "gap_end"],
    "scraper_state": ["scraper_id", "exchange", "symbol"],
    "bad_resolved_gaps": ["exchange", "symbol", "timestamp"],
}

# -------------------------------------------------
# Retry Settings
# -------------------------------------------------
RETRY_POLICY = dict(
    stop=stop_after_attempt(5),
    wait=wait_exponential(multiplier=1, min=2, max=10),
    retry=retry_if_exception_type(sqlalchemy.exc.SQLAlchemyError),
)

# -------------------------------------------------
# Connection handling
# -------------------------------------------------
_engine = None
_engine_low = None

def get_engine(low_concurrency=False):
    global _engine, _engine_low

    if low_concurrency and _engine_low is not None:
        return _engine_low
    if not low_concurrency and _engine is not None:
        return _engine

    root_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    config_path = os.path.join(root_dir, "config", "db.yaml")
    with open(config_path) as f:
        cfg = yaml.safe_load(f)

    url = (
        f"postgresql://{cfg['user']}:{cfg['password']}"
        f"@{cfg['host']}:{cfg['port']}/{cfg['database']}"
        f"?sslmode={cfg.get('sslmode', 'require')}"
    )

    engine = create_engine(
        url,
        poolclass=QueuePool,
        pool_size=3 if low_concurrency else 10,
        max_overflow=5 if low_concurrency else 20,
        pool_timeout=30,
        pool_pre_ping=True,
        connect_args={"options": "-c statement_timeout=30000"}
    )

    if low_concurrency:
        _engine_low = engine
    else:
        _engine = engine

    return engine

# -------------------------------------------------
# Convenience wrappers
# -------------------------------------------------
def write_df_to_sql(df, table, engine=None, if_exists="append"):
    if engine is None:
        engine = get_engine()
    df.to_sql(table, engine, if_exists=if_exists, index=False)

@retry(**RETRY_POLICY)
def read_df_from_sql(query, engine=None):
    if engine is None:
        engine = get_engine()
    return pd.read_sql(query, engine)

@retry(**RETRY_POLICY)
def upsert_df(df, table_name, engine=None, unique_constraint=None, conflict_cols=None, batch_size=1000, do_update=False):
    if engine is None:
        engine = get_engine()

    effective_constraint = (
        conflict_cols or unique_constraint or TABLE_UNIQUE_CONSTRAINTS.get(table_name)
    )
    if effective_constraint is None:
        raise ValueError(f"No unique constraint defined for table {table_name}.")

    if df.empty:
        return

    metadata = MetaData()
    table = Table(table_name, metadata, autoload_with=engine)

    with engine.begin() as conn:
        for start in range(0, len(df), batch_size):
            batch = df.iloc[start:start + batch_size].copy()

            for col in batch.columns:
                if pd.api.types.is_datetime64_any_dtype(batch[col]):
                    batch[col] = batch[col].astype(object).where(batch[col].notna(), None)

            rows = batch.to_dict(orient="records")
            if not rows:
                continue

            stmt = insert(table).values(rows)

            if do_update:
                update_cols = [col for col in batch.columns if col not in effective_constraint]
                stmt = stmt.on_conflict_do_update(
                    index_elements=effective_constraint,
                    set_={col: getattr(stmt.excluded, col) for col in update_cols}
                )
            else:
                stmt = stmt.on_conflict_do_nothing(index_elements=effective_constraint)

            try:
                conn.execute(stmt)
            except sqlalchemy.exc.DataError as e:
                print(f"[TEMPLOG] ❌ DataError during upsert to {table_name}: {e}")
                print(f"[TEMPLOG] Failed batch from index {start} to {start + len(batch)}")
                print(batch[["exchange", "symbol"]].head(2))
                print(batch.dtypes)
                raise
            except Exception as e:
                print(f"[TEMPLOG] ❌ Unexpected error during upsert to {table_name}: {e}")
                raise


@retry(**RETRY_POLICY)
def upsert_live_df(df, table_name, engine=None, unique_constraint=None, batch_size=1000):
    if df.empty:
        return

    if engine is None:
        engine = get_engine()

    if unique_constraint is None:
        unique_constraint = TABLE_UNIQUE_CONSTRAINTS.get(table_name)
        if unique_constraint is None:
            raise ValueError(f"No unique constraint defined for table {table_name} in TABLE_UNIQUE_CONSTRAINTS.")

    metadata = MetaData()
    table = Table(table_name, metadata, autoload_with=engine)

    with engine.begin() as conn:
        for start in range(0, len(df), batch_size):
            batch = df.iloc[start:start + batch_size].copy()

            # === Forcefully sanitize datetime NaT to None ===
            for col in batch.columns:
                if pd.api.types.is_datetime64_any_dtype(batch[col]):
                    batch[col] = batch[col].astype(object).where(batch[col].notna(), None)

            rows = batch.to_dict(orient="records")
            if not rows:
                continue

            stmt = insert(table).values(rows)
            update_cols = [col for col in batch.columns if col not in unique_constraint]
            stmt = stmt.on_conflict_do_update(
                index_elements=unique_constraint,
                set_={col: getattr(stmt.excluded, col) for col in update_cols}
            )

            try:
                conn.execute(stmt)
            except Exception as e:
                print(f"[TEMPLOG] ❌ Error during upsert_live_df to {table_name}: {e}")
                raise


@retry(**RETRY_POLICY)
def upsert_scraper_state(scraper_id: int,
                         exchange: str,
                         symbol: str,
                         last_scraped_at,
                         engine=None) -> None:
    if engine is None:
        engine = get_engine()

    meta = MetaData()
    st = Table("scraper_state", meta, autoload_with=engine)

    stmt = insert(st).values(
        scraper_id=scraper_id,
        exchange=exchange,
        symbol=symbol,
        last_scraped_at=last_scraped_at,
        updated_at=func.now(),
    ).on_conflict_do_update(
        index_elements=TABLE_UNIQUE_CONSTRAINTS["scraper_state"],
        set_={
            "last_scraped_at": last_scraped_at,
            "updated_at": func.now(),
        },
    )

    with engine.begin() as conn:
        conn.execute(stmt)
