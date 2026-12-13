"""Verify packaging failures identify the occupied output and preserve it."""

from pathlib import Path
import subprocess
import tempfile


def main() -> None:
    packaging = Path(__file__).resolve().parents[2] / "crates/nod-desktop/packaging"
    with tempfile.TemporaryDirectory(prefix="nod-packaging-") as directory:
        root = Path(directory)
        for name in ("bin", "web", "pg"):
            (root / name).mkdir()
        for name in ("bin/nod-desktop", "bin/nod-server", "pg/initdb", "pg/postgres", "pg/psql"):
            path = root / name
            path.touch()
            path.chmod(0o700)
        (root / "web/index.html").touch()

        for script, output, occupied in (
            ("stage-linux-bundle.sh", "linux dir", "linux dir/marker"),
            ("stage-linux-bundle.sh", "linux archive", "linux archive.tar.gz"),
            ("build-macos-app.sh", "Nod CI.app", "Nod CI.app/marker"),
        ):
            marker = root / occupied
            marker.parent.mkdir(parents=True, exist_ok=True)
            marker.write_text("keep me", encoding="utf-8")
            conflict = marker.parent if marker.name == "marker" else marker
            result = subprocess.run(
                ["sh", packaging / script, "bin", "web", "pg", output],
                cwd=root,
                capture_output=True,
                text=True,
                check=False,
            )
            assert result.returncode == 1, result
            assert str(conflict) in result.stderr and "before retrying" in result.stderr, result.stderr
            assert marker.read_text(encoding="utf-8") == "keep me"
            print(f"{script} identifies and preserves {conflict.name!r}")


if __name__ == "__main__":
    main()
