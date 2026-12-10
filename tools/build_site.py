"""Copies the page, the recording and the measured proof into site/ for a host that has no Kafka (GitHub Pages)."""
import pathlib
import shutil

ROOT = pathlib.Path(__file__).resolve().parent.parent
site = ROOT / "site"
shutil.rmtree(site, ignore_errors=True)
shutil.copytree(ROOT / "web", site)
(site / ".nojekyll").write_text("")
print("site/ built:", ", ".join(sorted(path.name for path in site.iterdir())))
