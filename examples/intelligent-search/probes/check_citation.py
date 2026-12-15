#!/usr/bin/env python3
"""Report citation presence as a scalar and retain extracted IDs as diagnostics."""

import json
import re
import sys


CITATION = re.compile(r"\[([A-Za-z0-9][A-Za-z0-9_-]*)\]")


def main() -> None:
    payload = json.load(sys.stdin)
    answer = payload.get("answer")
    answer_text = answer if isinstance(answer, str) else ""
    citations = CITATION.findall(answer_text)
    print(
        json.dumps(
            {
                "citation_gap": int(not citations),
                "citation_count": len(citations),
                "citation_ids": citations,
            }
        )
    )


if __name__ == "__main__":
    main()
