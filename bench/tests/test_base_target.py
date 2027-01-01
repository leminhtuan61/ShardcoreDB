"""Tests for the shardcoredb-base target: bench/base_source.sh and its
service in the compose files.

Run with: python3 -m unittest discover -s bench/tests
"""

import os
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


class FeaturesTargetTest(unittest.TestCase):
    """The shardcoredb-features target: the checkout built with cargo features."""

    def test_the_build_gets_the_features_and_a_target_directory_of_its_own(self):
        compose = (BENCH / "docker-compose.yml").read_text()
        features = service(compose, "shardcoredb-features")
        self.assertIn('        FEATURES: "${SHARDCOREDB_FEATURES:-}"', features)
        self.assertIn("        TARGET_SUBDIR: features", features)
        self.assertIn("      context: ..", features)
        self.assertIn("      dockerfile: bench/shardcoredb.Dockerfile", features)
        self.assertIn("    image: scbench-shardcoredb-features:local", features)
        # The default build passes neither argument.
        default = service(compose, "shardcoredb")
        self.assertFalse([line for line in default if "FEATURES" in line or "TARGET_SUBDIR" in line])

    def test_it_runs_with_the_command_of_the_default_build(self):
        compose = (BENCH / "docker-compose.yml").read_text()
        self.assertIn("    command: *shardcoredb-command", service(compose, "shardcoredb-features"))
        # A plain server: nothing of the replicated start in its flags.
        self.assertNotIn("--peers", compose[compose.index("command: &shardcoredb-command") :].split("\n\n")[0])

    def test_the_dockerfile_builds_and_copies_from_the_same_directory(self):
        text = (BENCH / "shardcoredb.Dockerfile").read_text()
        self.assertIn('ARG TARGET_SUBDIR=""', text)
        self.assertIn('${TARGET_SUBDIR:+--target-dir "target/$TARGET_SUBDIR"}', text)
        self.assertIn('cp "target/${TARGET_SUBDIR:+$TARGET_SUBDIR/}release/shardcoredb"', text)

    def test_the_default_build_runs_the_commands_it_ran_before(self):
        # With no argument the shell words of the build step are those of the
        # Dockerfile before the features target: the same binary.
        text = (BENCH / "shardcoredb.Dockerfile").read_text()
        step = text[text.index("cargo build") : text.index("# Same base")]
        script = 'FEATURES="" TARGET_SUBDIR=""; set -- ' + step.replace("\\\n", " ").replace("&&", "")
        words = subprocess.run(
            ["bash", "-c", script + '\nprintf "%s " "$@"'], capture_output=True, text=True, check=True
        ).stdout.split()
        self.assertEqual(
            words,
            "cargo build --release --locked -p shardcoredb"
            " cp target/release/shardcoredb /usr/local/bin/shardcoredb".split(),
        )

    def test_run_sh_knows_the_target(self):
        run = (BENCH / "run.sh").read_text()
        self.assertIn("shardcoredb|shardcoredb-base|shardcoredb-base[23]|shardcoredb-features|shardcoredb-split) echo 7383 ;;", run)
        self.assertIn('shardcoredb|shardcoredb-base|shardcoredb-base[23]|shardcoredb-features|shardcoredb-split) echo "$SHARDCOREDB_THREADS" ;;', run)
        self.assertIn('echo "shardcoredb-features: features=$SHARDCOREDB_FEATURES"', run)
        self.assertIn("    shardcoredb|shardcoredb-base|shardcoredb-base[23]|shardcoredb-features|shardcoredb-split)\n      sum=", run)

    def test_run_sh_refuses_the_target_without_features(self):
        # Before anything is written: no results directory is left behind.
        run_id = "test-features-refused"
        env = {"PATH": os.environ["PATH"], "TARGETS": "shardcoredb-features", "TESTS": "get", "RUN_ID": run_id}
        result = subprocess.run([str(BENCH / "run.sh")], env=env, capture_output=True, text=True, check=False)
        self.assertFalse((BENCH / "results" / run_id).exists())
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("needs SHARDCOREDB_FEATURES", result.stderr)


class SplitTargetTest(unittest.TestCase):
    """The shardcoredb-split target: the default build with --multi-key split."""

    def test_only_the_option_differs_from_the_default_target(self):
        def flags(lines):
            start = next(i for i, line in enumerate(lines) if line.startswith("    command:"))
            return [line.strip()[2:] for line in lines[start + 1 :] if line.strip().startswith("- ")]

        compose = (BENCH / "docker-compose.yml").read_text()
        default, split = service(compose, "shardcoredb"), service(compose, "shardcoredb-split")
        self.assertEqual(flags(split), flags(default) + ["--multi-key", "split"])
        self.assertIn("      context: ..", split)
        self.assertIn("      dockerfile: bench/shardcoredb.Dockerfile", split)
        self.assertIn("    image: scbench-shardcoredb-split:local", split)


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

    def test_the_further_base_images_are_built_like_the_first(self):
        compose = (BENCH / "docker-compose.yml").read_text()
        for n in ("2", "3"):
            with self.subTest(target=f"shardcoredb-base{n}"):
                base = service(compose, f"shardcoredb-base{n}")
                self.assertIn(
                    f'      context: "${{SHARDCOREDB_BASE{n}_CONTEXT:-./results/base-src/unset}}"', base
                )
                self.assertIn("      dockerfile: shardcoredb.Dockerfile", base)
                self.assertIn(f"    image: scbench-shardcoredb-base{n}:local", base)
                self.assertIn(f"    container_name: scbench-shardcoredb-base{n}", base)
                self.assertIn("    command: *shardcoredb-command", base)

    def test_run_sh_refuses_a_further_base_target_without_its_commit(self):
        # Before anything is written: no results directory is left behind.
        for n in ("2", "3"):
            run_id = f"test-base{n}-refused"
            env = {
                "PATH": os.environ["PATH"],
                "TARGETS": f"shardcoredb shardcoredb-base{n}",
                "TESTS": "get",
                "RUN_ID": run_id,
            }
            result = subprocess.run(
                [str(BENCH / "run.sh")], env=env, capture_output=True, text=True, check=False
            )
            with self.subTest(target=f"shardcoredb-base{n}"):
                self.assertFalse((BENCH / "results" / run_id).exists())
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(f"needs SHARDCOREDB_BASE{n}_REF", result.stderr)

    def test_run_sh_gives_the_base_target_the_port_and_threads_of_shardcoredb(self):
        run = (BENCH / "run.sh").read_text()
        self.assertIn("    shardcoredb|shardcoredb-base|shardcoredb-base[23]|shardcoredb-features|shardcoredb-split) echo 7383 ;;", run)
        self.assertIn(
            '    shardcoredb|shardcoredb-base|shardcoredb-base[23]|shardcoredb-features|shardcoredb-split) echo "$SHARDCOREDB_THREADS" ;;', run
        )


if __name__ == "__main__":
    unittest.main()
