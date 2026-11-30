from __future__ import annotations

from src.group_rs import add_group_rs_changes
from src.webapp.repositories.group_rs_repository import GroupRsRepository


class GroupRsService:
    def __init__(self, repository: GroupRsRepository):
        self.repository = repository

    def get_payload(self, session: str | None = None) -> dict:
        dates = self.repository.dates()
        selected = session or (dates[0] if dates else None)
        snapshot = self.repository.load(selected) if selected else None
        if snapshot is None:
            return dict(available=False, dates=dates, session=selected, groups=[], members=[])
        history = {date: old for date in snapshot['comparison_dates'].values() if (old := self.repository.load(date)) is not None}
        return dict(available=True, dates=dates, **add_group_rs_changes(snapshot, history))
