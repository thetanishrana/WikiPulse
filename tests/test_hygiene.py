import importlib.util
from pathlib import Path

spec = importlib.util.spec_from_file_location(
    "check_hygiene", Path(__file__).parent.parent / "scripts" / "check_hygiene.py"
)
h = importlib.util.module_from_spec(spec)
spec.loader.exec_module(h)


def test_ai_tool_files_are_flagged():
    paths = ["CLAUDE.md", "sub/AGENTS.md", ".claude/settings.json", ".cursorrules",
             ".github/copilot-instructions.md", "README.md", "docs/PLAN.md", "common/schema.py"]
    flagged = [p.split(": ")[1] for p in h.check_paths(paths)]
    assert flagged == ["CLAUDE.md", "sub/AGENTS.md", ".claude/settings.json", ".cursorrules",
                       ".github/copilot-instructions.md"]


def test_secret_files_are_flagged_but_env_example_is_not():
    assert h.check_paths([".env.example", "config.yaml"]) == []
    assert len(h.check_paths([".env", "keys/server.pem", "deploy.key"])) == 3


def test_secret_content_is_flagged():
    fake_aws = "AKIA" + "ABCDEFGHIJKLMNOP"
    fake_salt = "WIKIPULSE_SALT=" + "0123456789abcdef0123"
    ok = {"a.py": "x = 1", ".env.example": "WIKIPULSE_SALT=change-me"}
    assert h.check_contents(ok) == []
    assert len(h.check_contents({"a.py": fake_aws, "b.txt": fake_salt})) == 2


def test_ai_attribution_in_messages_is_flagged():
    bad = "Add thing\n\nCo-Authored-By: " + "Cla" + "ude <noreply@anthropic.com>"
    assert h.check_message(bad)
    assert h.check_message("Add thing\n\n" + "\U0001F916" + " Generated with " + "Cla" + "ude Code")
    assert h.check_message("Add the streaming job\n\nSpark job, tests, config.") == []
    assert h.check_message("Generated with Spark's schema inference") == []
