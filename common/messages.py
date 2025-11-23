import json
from dataclasses import dataclass, asdict
from typing import Tuple, Dict, Any


@dataclass
class Message:
    type: str

    def to_json(self) -> str:
        return json.dumps(asdict(self))

    @staticmethod
    def from_json(raw: str) -> Dict[str, Any]:
        return json.loads(raw)


@dataclass
class State(Message):
    taxi_id: str
    pos: Tuple[int, int]
    status: str
