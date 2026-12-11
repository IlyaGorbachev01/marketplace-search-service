from dataclasses import dataclass
from typing import Literal

AdEventKind = Literal["ad.created", "ad.updated", "ad.moderated", "ad.deleted"]


@dataclass(frozen=True)
class AdEvent:
    kind: AdEventKind
    ad_id: int
