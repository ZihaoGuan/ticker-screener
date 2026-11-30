from __future__ import annotations

import datetime as dt
import json
from pathlib import Path
from tempfile import NamedTemporaryFile

from src.group_rs import MODEL_VERSION

_SCHEMA = '''CREATE TABLE IF NOT EXISTS group_rs_snapshots (
    session DATE NOT NULL, model_version TEXT NOT NULL, payload JSONB NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), PRIMARY KEY(session, model_version)
)'''


class GroupRsRepository:
    def __init__(self, *, database_url: str = '', artifacts_dir: Path):
        self.database_url = database_url.strip()
        self.folder = artifacts_dir / 'group_rs' / MODEL_VERSION

    def save(self, snapshot: dict) -> None:
        session = dt.date.fromisoformat(snapshot['session']).isoformat()
        if snapshot['model_version'] != MODEL_VERSION:
            raise ValueError('Snapshot model mismatch')
        payload = json.dumps(snapshot, allow_nan=False)
        if self.database_url:
            import psycopg
            with psycopg.connect(self.database_url) as conn:
                conn.execute(_SCHEMA)
                conn.execute('''INSERT INTO group_rs_snapshots(session, model_version, payload) VALUES (%s,%s,%s::jsonb)
                    ON CONFLICT(session, model_version) DO UPDATE SET payload=EXCLUDED.payload, updated_at=NOW()''',
                    (session, MODEL_VERSION, payload))
        # Also preserve a portable artifact; database errors never become a successful file-only run.
        self.folder.mkdir(parents=True, exist_ok=True)
        with NamedTemporaryFile(mode='w', dir=self.folder, delete=False) as f:
            f.write(payload)
            temp = Path(f.name)
        temp.replace(self.folder / f'{session}.json')

    def dates(self) -> list[str]:
        if self.database_url:
            import psycopg
            try:
                with psycopg.connect(self.database_url) as conn:
                    return [str(r[0]) for r in conn.execute('SELECT session FROM group_rs_snapshots WHERE model_version=%s ORDER BY session DESC', (MODEL_VERSION,)).fetchall()]
            except psycopg.errors.UndefinedTable:
                return []
        return sorted((p.stem for p in self.folder.glob('????-??-??.json')), reverse=True)

    def load(self, session: str) -> dict | None:
        session = dt.date.fromisoformat(session).isoformat()
        if self.database_url:
            import psycopg
            try:
                with psycopg.connect(self.database_url) as conn:
                    row = conn.execute('SELECT payload FROM group_rs_snapshots WHERE session=%s AND model_version=%s', (session, MODEL_VERSION)).fetchone()
                    return row[0] if row else None
            except psycopg.errors.UndefinedTable:
                return None
        path = self.folder / f'{session}.json'
        return json.loads(path.read_text()) if path.exists() else None
