"""Exercise the production swap helper on synthetic files, never real services."""
from pathlib import Path
import subprocess
import tempfile
import unittest


HELPER = Path(__file__).resolve().parents[2] / "deploy/frontend-runtime-swap.sh"


class FrontendRuntimeSwapTests(unittest.TestCase):
    def test_full_release_swap_and_rollback(self):
        self._exercise(partial=False)

    def test_partial_swap_restores_every_previous_artifact(self):
        self._exercise(partial=True)

    def _exercise(self, *, partial):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            live, source, stage, backup = (root / name for name in ("live", "source", "stage", "backup"))
            for path in (live, source, stage, backup):
                path.mkdir()
            for path, version in ((live, "old"), (source, "new")):
                for folder in (".next", "node_modules", "public"):
                    (path / folder).mkdir()
                    (path / folder / "content").write_text(version)
                (path / ".next/BUILD_ID").write_text(version)
                (path / "package.json").write_text(version)
            (live / "next.config.js").write_text("old config")
            (source / "next.config.mjs").write_text("new config")
            (source / "package-lock.json").write_text("new lock")
            (live / ".env.local").write_text("local runtime only")
            (source / ".env.local").write_text("do not install")

            script = """
set -euo pipefail
source "$1"
live="$2"; source_dir="$3"; stage="$4"; backup="$5"
frontend_prepare_runtime "$source_dir" "$stage"
if [[ "$6" == partial ]]; then
  mv() {
    if [[ "$2" == "$stage/package.json" ]]; then return 1; fi
    command mv "$@"
  }
  if frontend_swap_runtime "$live" "$stage" "$backup"; then exit 7; fi
  unset -f mv
else
  frontend_swap_runtime "$live" "$stage" "$backup"
  [[ "$(cat "$live/.next/BUILD_ID")" == new ]]
  [[ "$(cat "$live/node_modules/content")" == new ]]
  [[ "$(cat "$live/public/content")" == new ]]
  [[ "$(cat "$live/package.json")" == new ]]
  [[ "$(cat "$live/package-lock.json")" == "new lock" ]]
  [[ "$(cat "$live/next.config.mjs")" == "new config" ]]
  [[ ! -e "$live/next.config.js" ]]
fi
[[ "$(cat "$live/.env.local")" == "local runtime only" ]]
frontend_rollback_runtime "$live" "$stage" "$backup"
"""
            subprocess.run(["bash", "-c", script, "_", str(HELPER), str(live),
                            str(source), str(stage), str(backup), "partial" if partial else "full"],
                           check=True, timeout=10)
            for name in (".next/content", ".next/BUILD_ID", "node_modules/content", "public/content", "package.json"):
                self.assertEqual((live / name).read_text(), "old")
            self.assertEqual((live / "next.config.js").read_text(), "old config")
            self.assertEqual((live / ".env.local").read_text(), "local runtime only")
            self.assertFalse((live / "next.config.mjs").exists())
            self.assertFalse((live / "package-lock.json").exists())
