"""Rollback drill using a private temporary table shadowing the WP8 table."""
from unittest.mock import patch

from . import dense
from .index import load


def main():
    index = load()
    with dense.connect() as db:
        db.execute("CREATE TEMP TABLE wp8_passages (LIKE public.wp8_passages INCLUDING ALL)")
        db.execute("INSERT INTO wp8_passages SELECT * FROM public.wp8_passages")
        db.commit()
        before = db.execute("SELECT * FROM wp8_passages ORDER BY position").fetchall()
        db.commit()
        if len(before) != len(index["rows"]):
            raise ValueError("Build dense vectors first")
        # A nested transaction rolls back injected failures without closing this session.
        from contextlib import contextmanager

        @contextmanager
        def private_connection():
            with db.transaction():
                yield db

        def interrupt(texts):
            if db.execute("SELECT count(*) FROM wp8_passages").fetchone()[0] == 16:
                raise InterruptedError("second batch")
            return [before[0][2]] * len(texts)

        with patch.object(dense, "connect", private_connection), \
                patch.object(dense, "snapshot", return_value="drill"), \
                patch.object(dense, "embed", interrupt):
            try:
                dense.publish(index)
            except InterruptedError as exc:
                if str(exc) != "second batch":
                    raise
            else:
                raise AssertionError("Interruption did not occur")
        if db.execute("SELECT * FROM wp8_passages ORDER BY position").fetchall() != before:
            raise AssertionError("Rollback did not restore original vectors")
        print("Rollback verified for", len(before), "rows")


if __name__ == "__main__":
    main()
