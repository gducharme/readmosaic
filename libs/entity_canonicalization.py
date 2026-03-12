"""Entity normalization and resolution helpers for Muninn ingestion."""
from __future__ import annotations

import re
from dataclasses import dataclass
from difflib import SequenceMatcher


SPACEY_PUNCT_RE = re.compile(r"[_\-/]+")
NON_WORD_RE = re.compile(r"[^\w\s]")
MULTISPACE_RE = re.compile(r"\s+")


@dataclass(frozen=True)
class EntityCandidate:
    name: str
    entity_type: str


@dataclass(frozen=True)
class KnownEntity:
    name: str
    entity_type: str


@dataclass(frozen=True)
class ResolutionResult:
    canonical_name: str
    entity_type: str
    strategy: str
    confidence: float


class EntityCanonicalizer:
    def __init__(
        self,
        known_entities: list[KnownEntity] | None = None,
        aliases: dict[str, str] | None = None,
        fuzzy_threshold: float = 0.9,
        medium_threshold: float = 0.8,
    ) -> None:
        self.fuzzy_threshold = fuzzy_threshold
        self.medium_threshold = medium_threshold
        self.aliases = {
            self.normalize_key(key): value for key, value in (aliases or {}).items()
        }
        self.session_cache: dict[tuple[str, str], ResolutionResult] = {}
        self.known_entities: list[KnownEntity] = list(known_entities or [])
        self._known_by_key: dict[tuple[str, str], KnownEntity] = {}
        self._name_to_type: dict[str, str] = {}

        for entity in self.known_entities:
            key = (self.normalize_key(entity.name), entity.entity_type.strip().lower())
            self._known_by_key[key] = entity
            self._name_to_type[entity.name] = entity.entity_type

    def normalize_key(self, value: str) -> str:
        text = value.strip().strip("\"'`")
        text = SPACEY_PUNCT_RE.sub(" ", text)
        text = NON_WORD_RE.sub(" ", text)
        text = MULTISPACE_RE.sub(" ", text).strip().lower()
        return text

    def resolve(self, candidate: EntityCandidate) -> ResolutionResult:
        raw_name = candidate.name.strip()
        entity_type = candidate.entity_type.strip().lower() or "other"
        normalized = self.normalize_key(raw_name)
        cache_key = (normalized, entity_type)

        cached = self.session_cache.get(cache_key)
        if cached is not None:
            return ResolutionResult(
                canonical_name=cached.canonical_name,
                entity_type=cached.entity_type,
                strategy="session_cache",
                confidence=cached.confidence,
            )

        exact = self._known_by_key.get(cache_key)
        if exact is not None:
            result = ResolutionResult(
                canonical_name=exact.name,
                entity_type=exact.entity_type,
                strategy="exact_normalized",
                confidence=1.0,
            )
            self.session_cache[cache_key] = result
            return result

        alias_target = self.aliases.get(normalized)
        if alias_target is not None:
            alias_type = self._name_to_type.get(alias_target, entity_type)
            result = ResolutionResult(
                canonical_name=alias_target,
                entity_type=alias_type,
                strategy="alias",
                confidence=0.99,
            )
            self.session_cache[cache_key] = result
            return result

        best = self._find_best_fuzzy_match(normalized, entity_type)
        if best is not None and best[1] >= self.medium_threshold:
            entity, score = best
            strategy = "fuzzy" if score >= self.fuzzy_threshold else "fuzzy_low_confidence"
            result = ResolutionResult(
                canonical_name=entity.name,
                entity_type=entity.entity_type,
                strategy=strategy,
                confidence=score,
            )
            self.session_cache[cache_key] = result
            return result

        canonical_name = self._canonical_display_name(raw_name)
        result = ResolutionResult(
            canonical_name=canonical_name,
            entity_type=entity_type,
            strategy="new",
            confidence=0.0,
        )
        self._register_new_entity(result)
        self.session_cache[cache_key] = result
        return result

    def _find_best_fuzzy_match(
        self, normalized: str, entity_type: str
    ) -> tuple[KnownEntity, float] | None:
        best_entity: KnownEntity | None = None
        best_score = 0.0
        for entity in self.known_entities:
            entity_key = self.normalize_key(entity.name)
            score = SequenceMatcher(None, normalized, entity_key).ratio()
            if entity.entity_type.strip().lower() == entity_type:
                score += 0.08
            else:
                score -= 0.08
            score = max(0.0, min(1.0, score))
            if score > best_score:
                best_entity = entity
                best_score = score
        if best_entity is None:
            return None
        return best_entity, best_score

    def _canonical_display_name(self, raw_name: str) -> str:
        collapsed = SPACEY_PUNCT_RE.sub(" ", raw_name)
        collapsed = MULTISPACE_RE.sub(" ", collapsed).strip()
        words = [word for word in collapsed.split(" ") if word]
        if not words:
            return raw_name.strip()
        canonical_words: list[str] = []
        for word in words:
            if word.isupper():
                canonical_words.append(word)
            elif len(word) <= 3 and any(ch.isupper() for ch in word):
                canonical_words.append(word)
            else:
                canonical_words.append(word[0].upper() + word[1:])
        return " ".join(canonical_words)

    def _register_new_entity(self, result: ResolutionResult) -> None:
        entity = KnownEntity(name=result.canonical_name, entity_type=result.entity_type)
        self.known_entities.append(entity)
        self._known_by_key[(self.normalize_key(entity.name), entity.entity_type)] = entity
        self._name_to_type[entity.name] = entity.entity_type
