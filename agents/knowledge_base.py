"""
Knowledge Base: append-only JSONL store of executed decisions and the
metrics they were made under. The Reasoner reads recent entries as
context; the Meta-Learner reflects on them to retune thresholds.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import List

from agents.contracts import ExperienceTuple

DEFAULT_PATH = Path("data/knowledge_base.jsonl")


class KnowledgeBase:
    def __init__(self, path: Path = DEFAULT_PATH):
        self._path = path
        self._path.parent.mkdir(parents=True, exist_ok=True)
        self._path.touch(exist_ok=True)

    def record(self, experience: ExperienceTuple) -> None:
        with self._path.open("a") as f:
            f.write(json.dumps(experience.to_dict()) + "\n")

    def recent(self, n: int = 50) -> List[ExperienceTuple]:
        lines = self._path.read_text().splitlines()
        return [ExperienceTuple.from_dict(json.loads(line)) for line in lines[-n:]]
