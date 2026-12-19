# Copyright 2026 Cohavora Authors.
# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

import unittest

from check_cleanroom import (
    DEPENDENCY_FORBIDDEN_RE,
    strip_standard_mpl2_secondary_clause,
)


class CleanroomLicenseClassifierTest(unittest.TestCase):
    def test_standard_mpl2_clause_is_allowed_while_genuine_gpl_blocked(self) -> None:
        mpl2 = (
            "Copyright (c) 2015 HashiCorp, Inc.\n\n"
            "Mozilla Public License, version 2.0\n\n"
            '1.12. "Secondary License"\n\n'
            "      means either the GNU General Public License, Version 2.0, the GNU Lesser\n"
            "      General Public License, Version 2.1, the GNU Affero General Public\n"
            "      License, Version 3.0, or any later versions of those licenses.\n"
        )
        cleaned = strip_standard_mpl2_secondary_clause(mpl2)
        self.assertIsNone(DEPENDENCY_FORBIDDEN_RE.search(cleaned))

        fake_mpl_with_extra_gpl = mpl2 + "\nAlso distributed under GNU Affero General Public License v3.\n"
        self.assertIsNotNone(
            DEPENDENCY_FORBIDDEN_RE.search(strip_standard_mpl2_secondary_clause(fake_mpl_with_extra_gpl))
        )

        pure_gpl = "GNU GENERAL PUBLIC LICENSE\nVersion 3, 29 June 2007\n"
        self.assertIsNotNone(
            DEPENDENCY_FORBIDDEN_RE.search(strip_standard_mpl2_secondary_clause(pure_gpl))
        )


if __name__ == "__main__":
    unittest.main()
