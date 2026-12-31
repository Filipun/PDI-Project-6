import os

from common import config


def test_dotenv_parsing(tmp_path, monkeypatch):
    env = tmp_path / ".env"
    env.write_text('# comment\nA=1\nB = two words  # inline\nC="quoted # not a comment"\nexport D=4\n'
                   'EMPTY=      # only a comment\nTAB=x\t# tab comment\nEXISTING=from-file\n')
    monkeypatch.setenv("EXISTING", "from-env")
    for k in ["A", "B", "C", "D", "EMPTY", "TAB"]:
        monkeypatch.delenv(k, raising=False)
    monkeypatch.setattr(config, "__file__", str(tmp_path / "services/common/config.py"))
    config._load_dotenv()
    assert (os.environ["A"], os.environ["B"], os.environ["C"], os.environ["D"]) == \
        ("1", "two words", "quoted # not a comment", "4")
    assert os.environ["EMPTY"] == "" and os.environ["TAB"] == "x"
    assert os.environ["EXISTING"] == "from-env"           # the environment wins
