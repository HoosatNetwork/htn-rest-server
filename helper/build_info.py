# encoding: utf-8
import os
from pathlib import Path

REPO_DIR = Path(__file__).resolve().parent.parent


def _commit_from_git_dir() -> str | None:
    """
    Reads the checked-out commit from .git without calling git, so it works in an image
    that has the clone but no git binary. Returns None when there is no usable .git.
    """
    git_dir = REPO_DIR / ".git"
    try:
        head = (git_dir / "HEAD").read_text().strip()
        if not head.startswith("ref: "):
            return head or None

        ref = head[5:]
        ref_file = git_dir / ref
        if ref_file.is_file():
            return ref_file.read_text().strip() or None

        for line in (git_dir / "packed-refs").read_text().splitlines():
            if line.endswith(" " + ref):
                return line.split(" ", 1)[0]
    except OSError:
        pass
    return None


def get_build_info() -> dict:
    """
    VERSION and GIT_COMMIT are set at image build time. Without GIT_COMMIT the commit is
    taken from the clone the server runs from.
    """
    return {
        "version": os.getenv("VERSION") or "tbd",
        "commit": os.getenv("GIT_COMMIT") or _commit_from_git_dir() or "unknown",
    }


BUILD_INFO = get_build_info()
