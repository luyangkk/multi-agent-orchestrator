from pathlib import Path
import unittest


ROOT = Path(__file__).resolve().parents[1]
SKILL_DIR = ROOT / "skills" / "dispatch-local-agents"


class SkillLayoutTest(unittest.TestCase):
    def test_skill_layout_and_frontmatter(self):
        skill_path = SKILL_DIR / "SKILL.md"
        self.assertTrue(skill_path.is_file())
        self.assertFalse((ROOT / "skills" / "dispatch_local_agents").exists())

        lines = skill_path.read_text(encoding="utf-8").splitlines()
        self.assertEqual(lines[0], "---")
        end = lines.index("---", 1)
        fields = {}
        for line in lines[1:end]:
            if line.strip():
                key, value = line.strip().split(":", 1)
                fields[key] = value.strip()

        self.assertEqual(fields["name"], SKILL_DIR.name)
        self.assertTrue(fields["description"])
        self.assertLessEqual(len(fields["description"]), 1024)
        self.assertEqual(fields["license"], "MIT")
        self.assertEqual(fields["capability"], "one-v1")


if __name__ == "__main__":
    unittest.main()
