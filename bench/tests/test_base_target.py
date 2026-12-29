"""Tests for the shardcoredb-base target: bench/base_source.sh and its
service in the compose files.

Run with: python3 -m unittest discover -s bench/tests
"""

import subprocess
import tempfile
import unittest
from pathlib import Path

BENCH = Path(__file__).resolve().parent.parent
SCRIPT = BENCH / "base_source.sh"


def git(*args, cwd=BENCH):
    return subprocess.run(
        ["git", *args], cwd=cwd, check=True, capture_output=True, text=True
    ).stdout.strip()


def service(compose: str, name: str) -> list[str]:
    """The lines of one service of a compose file, by indentation."""
    lines = compose.splitlines()
    start = lines.index(f"  {name}:")
    body = []
    for line in lines[start + 1 :]:
        if line.strip() and not line.startswith("    ") and not line.startswith("#"):
            break
        body.append(line)
    return body


class BaseSourceTest(unittest.TestCase):
    def run_script(self, ref, out):
        return subprocess.run(
            [str(SCRIPT), ref, out], capture_output=True, text=True, check=False
        )

    def test_extracts_the_committed_crates_of_a_ref(self):
        head = git("rev-parse", "HEAD")
        with tempfile.TemporaryDirectory() as out:
            result = self.run_script("HEAD", out)
            self.assertEqual(result.returncode, 0, result.stderr)
            commit, directory = result.stdout.split()
            self.assertEqual(commit, head)
            self.assertEqual(Path(directory), Path(out) / head)
            for name in ("Cargo.toml", "Cargo.lock", "shardcoredb.Dockerfile"):
                self.assertTrue((Path(directory) / name).is_file(), name)
            self.assertTrue((Path(directory) / "crates" / "shardcoredb").is_dir())
            # Only what the build needs: no bench/ or docs/.
            self.assertFalse((Path(directory) / "bench").exists())
            # The files are those of the commit.
            self.assertEqual(
                (Path(directory) / "Cargo.lock").read_text(),
                git("show", f"{head}:Cargo.lock") + "\n",
            )

    def test_the_base_build_has_a_cargo_cache_of_its_own(self):
        head = git("rev-parse", "HEAD")
        with tempfile.TemporaryDirectory() as out:
            directory = self.run_script("HEAD", out).stdout.split()[1]
            dockerfile = (Path(directory) / "shardcoredb.Dockerfile").read_text()
            self.assertIn(
                f"--mount=type=cache,id=shardcoredb-base-target-{head},target=/src/target ",
                dockerfile,
            )
            # The build step names the commit, so that docker's layer cache
            # never hands one commit's build step to another.
            self.assertIn(f"&& echo shardcoredb-base {head} && cargo build ", dockerfile)
            # Everything else is the Dockerfile of the checkout.
            original = (BENCH / "shardcoredb.Dockerfile").read_text()
            self.assertEqual(
                dockerfile.replace(f"id=shardcoredb-base-target-{head},", "").replace(
                    f"&& echo shardcoredb-base {head} ", ""
                ),
                original,
            )

    def test_the_build_step_of_another_commit_differs(self):
        parent = git("rev-parse", "HEAD~1")
        head = git("rev-parse", "HEAD")
        with tempfile.TemporaryDirectory() as out:
            steps = []
            for ref in (parent, head):
                directory = self.run_script(ref, out).stdout.split()[1]
                text = (Path(directory) / "shardcoredb.Dockerfile").read_text()
                steps.append([line for line in text.splitlines() if "cargo build" in line])
            self.assertNotEqual(steps[0], steps[1])

    def test_a_second_call_reuses_the_directory(self):
        with tempfile.TemporaryDirectory() as out:
            first = self.run_script("HEAD", out).stdout
            marker = Path(first.split()[1]) / "marker"
            marker.write_text("kept")
            second = self.run_script("HEAD", out)
            self.assertEqual(second.returncode, 0, second.stderr)
            self.assertEqual(first, second.stdout)
            self.assertTrue(marker.exists())

    def test_an_unknown_ref_is_an_error(self):
        with tempfile.TemporaryDirectory() as out:
            result = self.run_script("no-such-ref-for-this-test", out)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("is not a commit", result.stderr)
            self.assertEqual(list(Path(out).iterdir()), [])


class DockerfileTest(unittest.TestCase):
    def test_sources_are_touched_before_cargo_builds(self):
        # The target directory is a cache shared by every checkout: cargo
        # must not take sources older than its last build there for built.
        text = (BENCH / "shardcoredb.Dockerfile").read_text()
        touch = text.index("find Cargo.toml Cargo.lock crates -type f -exec touch {} +")
        self.assertLess(touch, text.index("cargo build --release"))
        self.assertLess(text.index("--mount=type=cache,target=/src/target"), touch)

    def test_env_txt_names_the_server_binaries(self):
        run = (BENCH / "run.sh").read_text()
        self.assertIn("--entrypoint sha256sum", run)
        self.assertIn('echo "shardcoredb binaries (sha256):$SHARDCOREDB_BINARIES"', run)


class ComposeTest(unittest.TestCase):
    def test_both_builds_run_with_the_same_command(self):
        for name in ("docker-compose.yml", "docker-compose.snapshot.yml"):
            compose = (BENCH / name).read_text()
            with self.subTest(compose=name):
                self.assertIn(
                    "    command: &shardcoredb-command", service(compose, "shardcoredb")
                )
                self.assertIn(
                    "    command: *shardcoredb-command",
                    service(compose, "shardcoredb-base"),
                )

    def test_the_base_image_is_built_from_the_prepared_context(self):
        base = service((BENCH / "docker-compose.yml").read_text(), "shardcoredb-base")
        self.assertIn('      context: "${SHARDCOREDB_BASE_CONTEXT:-./results/base-src/unset}"', base)
        self.assertIn("      dockerfile: shardcoredb.Dockerfile", base)
        self.assertIn("    container_name: scbench-shardcoredb-base", base)

    def test_run_sh_gives_the_base_target_the_port_and_threads_of_shardcoredb(self):
        run = (BENCH / "run.sh").read_text()
        self.assertIn("    shardcoredb|shardcoredb-base) echo 7383 ;;", run)
        self.assertIn('    shardcoredb|shardcoredb-base) echo "$SHARDCOREDB_THREADS" ;;', run)


if __name__ == "__main__":
    unittest.main()
