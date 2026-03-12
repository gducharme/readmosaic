from __future__ import annotations

import unittest

from libs.entity_canonicalization import (
    EntityCandidate,
    EntityCanonicalizer,
    KnownEntity,
)


class EntityCanonicalizationTests(unittest.TestCase):
    def test_normalization_collapses_spacing_and_punctuation(self) -> None:
        canonicalizer = EntityCanonicalizer()

        self.assertEqual(canonicalizer.normalize_key(" Omega_Mart "), "omega mart")
        self.assertEqual(canonicalizer.normalize_key("Omega-Mart"), "omega mart")
        self.assertEqual(canonicalizer.normalize_key('"Omega   Mart"'), "omega mart")

    def test_exact_and_alias_match_reuse_canonical_name(self) -> None:
        canonicalizer = EntityCanonicalizer(
            known_entities=[
                KnownEntity(name="Omega Mart", entity_type="location"),
                KnownEntity(name="John Sinclair", entity_type="person"),
            ],
            aliases={
                "omegamart": "Omega Mart",
                "john_sinclair": "John Sinclair",
            },
        )

        omega = canonicalizer.resolve(EntityCandidate(name="OmegaMart", entity_type="location"))
        john = canonicalizer.resolve(EntityCandidate(name="John_Sinclair", entity_type="person"))

        self.assertEqual(omega.canonical_name, "Omega Mart")
        self.assertEqual(omega.strategy, "alias")
        self.assertEqual(john.canonical_name, "John Sinclair")
        self.assertIn(john.strategy, {"alias", "exact_normalized"})

    def test_type_aware_fuzzy_match_prefers_same_type(self) -> None:
        canonicalizer = EntityCanonicalizer(
            known_entities=[
                KnownEntity(name="Dimensional Disclosure", entity_type="concept"),
                KnownEntity(name="Dimensional Disclosure Office", entity_type="organization"),
            ]
        )

        resolved = canonicalizer.resolve(
            EntityCandidate(name="Dimensional-Disclosure", entity_type="concept")
        )

        self.assertEqual(resolved.canonical_name, "Dimensional Disclosure")
        self.assertEqual(resolved.entity_type, "concept")
        self.assertIn(resolved.strategy, {"exact_normalized", "fuzzy"})

    def test_low_confidence_match_creates_new_canonical_entity(self) -> None:
        canonicalizer = EntityCanonicalizer(
            known_entities=[KnownEntity(name="Dramcorp", entity_type="organization")]
        )

        resolved = canonicalizer.resolve(
            EntityCandidate(name="Midnight Movie Sector", entity_type="location")
        )

        self.assertEqual(resolved.canonical_name, "Midnight Movie Sector")
        self.assertEqual(resolved.strategy, "new")

    def test_session_cache_reuses_first_resolution(self) -> None:
        canonicalizer = EntityCanonicalizer(
            known_entities=[KnownEntity(name="Omega Mart", entity_type="location")]
        )

        first = canonicalizer.resolve(EntityCandidate(name="Omega-Mart", entity_type="location"))
        second = canonicalizer.resolve(EntityCandidate(name="omega mart", entity_type="location"))

        self.assertEqual(first.canonical_name, "Omega Mart")
        self.assertEqual(second.canonical_name, "Omega Mart")
        self.assertEqual(second.strategy, "session_cache")


if __name__ == "__main__":
    unittest.main()
