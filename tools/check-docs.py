#!/usr/bin/env python3
"""Check repository documentation links offline, without optional dependencies."""
from pathlib import Path
import re
import sys
from urllib.parse import unquote, urlsplit

ROOT = Path(__file__).resolve().parents[1]
LINK = re.compile(r'\]\(\s*(<[^>]+>|[^\s)]+)(?:\s+"[^"]*")?\s*\)')


def main():
    failures = []
    files = [*sorted(ROOT.glob('*.md')), *sorted((ROOT / 'docs').rglob('*.md'))]
    count = 0
    for source in files:
        # Fenced examples may contain illustrative Markdown paths.
        text = re.sub(r'```[^\n]*\n.*?```', lambda m: '\n' * m[0].count('\n'), source.read_text(), flags=re.S)
        for match in LINK.finditer(text):
            target = match[1].strip('<>')
            parsed = urlsplit(target)
            if parsed.scheme or parsed.netloc or not parsed.path:
                continue
            count += 1
            path = (source.parent / unquote(parsed.path)).resolve()
            if not path.is_relative_to(ROOT) or not path.exists():
                line = text.count('\n', 0, match.start()) + 1
                failures.append(f'{source.relative_to(ROOT)}:{line}: missing local target {target}')
    for failure in failures:
        print(failure, file=sys.stderr)
    print(f'Checked {count} local links in {len(files)} documents; {len(failures)} failures.')
    return bool(failures)


if __name__ == '__main__':
    sys.exit(main())
