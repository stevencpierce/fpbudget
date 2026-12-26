"""Text after the last {% endblock %} of a page that extends another is never
rendered. budget.html lost a script that way for months (found 2026-12-25)."""
import pathlib
import re

ROOT = pathlib.Path(__file__).resolve().parents[2] / 'templates'


def test_nothing_after_the_last_endblock():
    lost = []
    for f in ROOT.rglob('*.html'):
        s = f.read_text(encoding='utf-8')
        if not re.search(r'{%-?\s*extends', s):
            continue
        parts = re.split(r'{%-?\s*endblock[^%]*%}', s)
        tail = re.sub(r'{#.*?#}', '', parts[-1], flags=re.S).strip()
        if len(parts) > 1 and tail:
            lost.append(f'{f.name}: {tail[:60]}')
    assert not lost, lost
