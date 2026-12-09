from pathlib import Path

import pytest

from deltasync.cli import main


def test_missing_local_file_is_a_one_line_error(tmp_path: Path) -> None:
    with pytest.raises(SystemExit, match="error: .*No such file"):
        main(["sync", str(tmp_path / "nope.txt")])


def test_unreachable_server_is_a_one_line_error() -> None:
    # Port 1 is never our server, so the connection is refused.
    with pytest.raises(SystemExit, match="error: could not connect to 127.0.0.1"):
        main(["versions", "photo.jpg", "--server", "http://127.0.0.1:1"])
