"""`HandlingFloor`: the one handling-floor value object and its shared coverage check."""

from __future__ import annotations

import unittest

from collector.docbank_publish import policy_reasons
from collector.evidence_batch import floor_violations
from collector.federation import FederationError, assert_handling_not_downgraded
from collector.handling import HandlingFloor, detect_handling

FLOOR = HandlingFloor("internal", False, ("SYN-A",))


def handling(scope: str = "internal", cui: bool = False, markings: tuple[str, ...] = ("SYN-A",)) -> dict[str, object]:
    return {"cui": cui, "markings": list(markings), "detected_banner": None, "source_scope": scope}


class HandlingFloorTests(unittest.TestCase):
    def test_default_is_the_restricted_non_cui_floor(self) -> None:
        self.assertEqual(HandlingFloor(), HandlingFloor("restricted", False, ()))

    def test_to_dict_lists_markings(self) -> None:
        self.assertEqual(FLOOR.to_dict(), {"source_scope": "internal", "cui": False, "markings": ["SYN-A"]})

    def test_covered_handling_has_no_violations(self) -> None:
        self.assertEqual(FLOOR.violations(handling()), [])
        self.assertEqual(FLOOR.violations(handling("public", markings=())), [])

    def test_each_stronger_field_is_reported_in_order(self) -> None:
        got = FLOOR.violations(handling("restricted", True, ("SYN-B", "SYN-A", "SYN-C")))
        self.assertEqual([v.kind for v in got], ["source_scope", "cui", "markings"])
        self.assertEqual([v.detail for v in got], ["restricted", None, ["SYN-B", "SYN-C"]])

    def test_detect_handling_applies_the_floor(self) -> None:
        got = detect_handling(b"plain", mime="text/plain", floor=HandlingFloor("internal", True, ("SYN-A",)))
        self.assertTrue(got["cui"])
        self.assertEqual(got["source_scope"], "internal")

    def test_callers_keep_their_error_classes_and_messages(self) -> None:
        strong = handling("restricted", True, ("SYN-B",))
        self.assertEqual(
            floor_violations(FLOOR, strong, owner="target vault"),
            [
                "source_scope 'restricted' is stronger than the target vault's declared 'internal'",
                "CUI handling is stronger than the target vault's non-CUI declaration",
                "markings not covered by the target vault floor: SYN-B",
            ],
        )
        self.assertEqual(
            policy_reasons("profile", FLOOR, strong), ["profile-source-scope", "profile-cui", "profile-markings"]
        )
        with self.assertRaisesRegex(
            FederationError, r"^peer: source_scope 'restricted' exceeds this profile's 'internal'$"
        ):
            assert_handling_not_downgraded(FLOOR, strong, label="peer")
        with self.assertRaisesRegex(FederationError, r"^peer: markings not covered by this profile: SYN-B$"):
            assert_handling_not_downgraded(FLOOR, handling(markings=("SYN-B",)), label="peer")
        with self.assertRaisesRegex(
            FederationError, r"^peer: CUI handling exceeds this profile's non-CUI declaration$"
        ):
            assert_handling_not_downgraded(FLOOR, handling(cui=True), label="peer")


if __name__ == "__main__":
    unittest.main()
