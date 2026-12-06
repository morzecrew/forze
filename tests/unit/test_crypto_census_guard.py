"""Crypto census guard: every direct crypto call site in ``src/`` has a classified row.

``tests/unit/crypto_census.toml`` holds one ``[[site]]`` row per logical site: a function,
keyed by its path and enclosing qualname (a class body or an attrs factory counts as the
class, module level as ``<module>``), never by line number. A row records the exact set of
primitives the walk finds there, the purpose they serve, the algorithm and the strength the
code actually uses, whether an external protocol fixes the construction, and any recorded
classification finding with its owner.

The walk resolves each file's imports, so an alias does not hide a call. A **trigger** is
any reference outside a type annotation that resolves to:

* the stdlib modules ``hashlib``, ``hmac`` and ``ssl``, or ``secrets.compare_digest``,
  ``uuid.uuid3`` and ``uuid.uuid5``;
* the third-party modules ``cryptography``, ``jwt``, ``argon2`` and ``fido2``;
* forze's generic entropy and fingerprint seams (:data:`_SEAMS`), whose callers decide the
  purpose;
* a provider class, recognised by method shape alone, so a cloud KMS or a remote signer is
  found though its cryptography runs out of sight: ``generate_data_key`` with
  ``unwrap_data_key`` (a key manager), or ``sign`` with ``verification_key`` (a token
  signer). A ``Protocol`` that declares the shape is a contract, not a provider.

A helper whose purpose is fixed calls a trigger itself, so it is classified once where it is
defined, and its callers are not sites.

The guard fails in both directions, each failure naming the path, the function, the
primitives and the file to edit: a site with no row (**unclassified**), a row with no site
(**stale**), a row whose primitives differ from the walk's (**drifted**), and a row that
breaks the schema (**malformed**). A ``test_double`` row outside ``src/forze_mock/`` is
malformed too.
"""

from __future__ import annotations

import ast
import tomllib
from collections import defaultdict
from pathlib import Path
from typing import Any

import pytest

from tests.support.source_scan import ROOT, SRC, import_bindings, iter_source_files, rel

# ----------------------- #

_CENSUS = Path(__file__).with_name("crypto_census.toml")

_TRIGGER_MODULES: frozenset[str] = frozenset(
    {"hashlib", "hmac", "ssl", "cryptography", "jwt", "argon2", "fido2"}
)
_TRIGGER_NAMES: frozenset[str] = frozenset({"secrets.compare_digest", "uuid.uuid3", "uuid.uuid5"})
_SEAMS: frozenset[str] = frozenset(
    {
        "secure_random_bytes",
        "secure_token_urlsafe",
        "stable_fingerprint",
        "stable_payload_fingerprint",
        "secret_dedup_fingerprint",
        "connection_string_fingerprint",
    }
)
_PROVIDER_SHAPES: dict[str, frozenset[str]] = {
    "provider:KeyManagementPort": frozenset({"generate_data_key", "unwrap_data_key"}),
    "provider:SignerPort": frozenset({"sign", "verification_key"}),
}

# The crypto purposes, spelled as the purpose enum will spell them.
_SECURITY_PURPOSES: frozenset[str] = frozenset(
    {
        "aead_storage",
        "deterministic",
        "key_wrap",
        "kem",
        "signature",
        "mac",
        "kdf",
        "password_hash",
        "commitment",
        "bearer_secret",
        "transport",
    }
)
_NON_SECURITY_PURPOSES: frozenset[str] = frozenset(
    {"fingerprint", "pseudonym", "identifier", "simulation", "test_double"}
)
_PURPOSES = _SECURITY_PURPOSES | _NON_SECURITY_PURPOSES

_FINDING_CODES: frozenset[str] = frozenset(
    {
        "hash-as-kdf",
        "short-floor",
        "aes-128-siv",
        "secret-input-fast-hash",
        "guessable-digest",
        "verification-substitute",
        "unauthenticated-digest",
        "not-a-commitment",
        "no-provider-context",
        "unused-seam",
        "test-double",
    }
)

_REQUIRED: dict[str, type] = {
    "path": str,
    "function": str,
    "primitives": list,
    "purpose": str,
    "algorithm": str,
    "strength": str,
    "protocol_fixed": bool,
    "owner": str,
}
_OPTIONAL: dict[str, tuple[type, Any]] = {
    "protocol": (str, ""),
    "findings": (list, []),
    "note": (str, ""),
}

_MOCK_PREFIX = "src/forze_mock/"

# ....................... #


def _trigger(name: str) -> str | None:
    """The primitive a resolved dotted *name* is, or ``None``.

    A seam counts when it comes from forze, from a relative import, or from a definition
    in the same module (a bare name); it is reported by its bare name.
    """

    if name in _TRIGGER_NAMES or name.split(".", 1)[0] in _TRIGGER_MODULES:
        return name

    seam = name.rsplit(".", 1)[-1]

    if seam in _SEAMS and (name == seam or name.startswith(("forze", "."))):
        return seam

    return None


class _SiteWalker(ast.NodeVisitor):
    """Collects ``{enclosing qualname: primitives}`` for one module."""

    def __init__(self, tree: ast.Module) -> None:
        modules, names = import_bindings(tree)
        self.bound: dict[str, str] = dict(modules)

        for local, (module, name) in names.items():
            self.bound[local] = f"{module}{'' if module.endswith('.') else '.'}{name}"

        # A seam called inside the module that defines it.
        for node in tree.body:
            if isinstance(node, ast.FunctionDef) and node.name in _SEAMS:
                self.bound.setdefault(node.name, node.name)

        self.scope: list[str] = []
        self.sites: dict[str, set[str]] = defaultdict(set)

    def _add(self, primitive: str) -> None:
        self.sites[".".join(self.scope) or "<module>"].add(primitive)

    def _is_protocol(self, node: ast.ClassDef) -> bool:
        # A base counts by what it resolves to, so `Protocol as Interface` is still one.
        for base in node.bases:
            target = base.value if isinstance(base, ast.Subscript) else base

            if isinstance(target, ast.Attribute):
                name = target.attr

            elif isinstance(target, ast.Name):
                name = self.bound.get(target.id, target.id).rsplit(".", 1)[-1]

            else:
                continue

            if name == "Protocol":
                return True

        return False

    def visit_FunctionDef(self, node: ast.FunctionDef | ast.AsyncFunctionDef) -> None:
        self.scope.append(node.name)

        # The return annotation is skipped; ``visit_arg`` skips the argument annotations.
        for child in (*node.decorator_list, node.args, *node.body):
            self.visit(child)

        self.scope.pop()

    visit_AsyncFunctionDef = visit_FunctionDef

    def visit_ClassDef(self, node: ast.ClassDef) -> None:
        self.scope.append(node.name)
        methods = {
            child.name
            for child in node.body
            if isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef))
        }

        if not self._is_protocol(node):
            for label, shape in _PROVIDER_SHAPES.items():
                if shape <= methods:
                    self._add(label)

        self.generic_visit(node)
        self.scope.pop()

    def visit_arg(self, node: ast.arg) -> None:
        return

    def visit_AnnAssign(self, node: ast.AnnAssign) -> None:
        self.visit(node.target)

        if node.value is not None:
            self.visit(node.value)

    def visit_Attribute(self, node: ast.Attribute) -> None:
        parts: list[str] = []
        root: ast.expr = node

        while isinstance(root, ast.Attribute):
            parts.append(root.attr)
            root = root.value

        if isinstance(root, ast.Name) and root.id in self.bound:
            primitive = _trigger(".".join((self.bound[root.id], *reversed(parts))))

            if primitive is not None:
                self._add(primitive)
                return

        self.generic_visit(node)

    def visit_Name(self, node: ast.Name) -> None:
        if node.id in self.bound and (primitive := _trigger(self.bound[node.id])):
            self._add(primitive)


def scan_sites(src: Path = SRC) -> dict[tuple[str, str], set[str]]:
    """Every crypto site under *src*, keyed by (path from *src*'s parent, qualname)."""

    sites: dict[tuple[str, str], set[str]] = {}

    for path in iter_source_files(src):
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        walker = _SiteWalker(tree)
        walker.visit(tree)

        for function, primitives in walker.sites.items():
            sites[(rel(path, src.parent), function)] = primitives

    return sites


def load_rows(census: Path = _CENSUS) -> list[dict[str, Any]]:
    data = tomllib.loads(census.read_text(encoding="utf-8"))

    return list(data.get("site", []))


# ....................... #


def _row_problems(row: dict[str, Any]) -> list[str]:
    problems = [f"missing `{key}`" for key in _REQUIRED if key not in row]
    problems += [
        f"unknown key `{key}`" for key in row if key not in _REQUIRED and key not in _OPTIONAL
    ]
    types = _REQUIRED | {key: kind for key, (kind, _) in _OPTIONAL.items()}
    problems += [
        f"`{key}` must be a {types[key].__name__}"
        for key, value in row.items()
        if key in types and not isinstance(value, types[key])
    ]

    if problems:
        return problems

    full = {key: default for key, (_, default) in _OPTIONAL.items()} | row
    purpose, strength = full["purpose"], full["strength"].strip()

    if not full["primitives"] or not all(isinstance(p, str) for p in full["primitives"]):
        problems.append("`primitives` must list at least one primitive")

    if purpose not in _PURPOSES:
        problems.append(f"unknown purpose {purpose!r} (one of {', '.join(sorted(_PURPOSES))})")

    if not full["algorithm"].strip():
        problems.append("`algorithm` is empty")

    if purpose in _SECURITY_PURPOSES and strength in ("", "n/a"):
        problems.append(f"a {purpose} row needs a `strength`: the key size the code uses")

    if purpose in _NON_SECURITY_PURPOSES and strength != "n/a":
        problems.append(f'a {purpose} row has no strength: write `strength = "n/a"`')

    unknown = sorted(set(full["findings"]) - _FINDING_CODES)

    if unknown:
        problems.append(f"unknown finding code(s) {', '.join(map(repr, unknown))}")

    if full["protocol_fixed"] and not full["protocol"].strip():
        problems.append("`protocol_fixed = true` needs the `protocol` that fixes it")

    if not full["protocol_fixed"] and full["protocol"]:
        problems.append("`protocol` is set but `protocol_fixed` is false")

    if not full["owner"].strip():
        problems.append("`owner` is empty")

    if purpose == "test_double" and not full["path"].startswith(_MOCK_PREFIX):
        problems.append(f"purpose test_double is allowed only under {_MOCK_PREFIX}")

    return problems


def census_problems(
    sites: dict[tuple[str, str], set[str]],
    rows: list[dict[str, Any]],
    census: str = rel(_CENSUS, ROOT),
) -> list[str]:
    """Every way *rows* and *sites* disagree, one message per problem."""

    problems: list[str] = []
    seen: dict[tuple[str, str], dict[str, Any]] = {}

    for row in rows:
        key = (str(row.get("path", "?")), str(row.get("function", "?")))
        listed = sorted(map(str, row.get("primitives", []) or []))
        where = f"{key[0]} :: {key[1]} [{', '.join(listed)}]"

        for reason in _row_problems(row):
            problems.append(f"malformed: {where}: {reason}; fix the row in {census}")

        if key in seen:
            problems.append(
                f"malformed: {where}: a second row for this site; merge them in {census}"
            )
            continue

        seen[key] = row
        found = sites.get(key)

        if found is None:
            problems.append(
                f"stale: {where}: no crypto call is left in this function; remove or move "
                f"the row in {census}"
            )

        elif set(listed) != found:
            problems.append(
                f"drifted: {where}: the code now uses [{', '.join(sorted(found))}]; update "
                f"`primitives` and re-check the classification in {census}"
            )

    for key, found in sorted(sites.items()):
        if key not in seen:
            problems.append(
                f"unclassified: {key[0]} :: {key[1]} [{', '.join(sorted(found))}]: no row "
                f"classifies this site; add a [[site]] row to {census}"
            )

    return problems


# ....................... #


def test_census_matches_source() -> None:
    problems = census_problems(scan_sites(), load_rows())

    assert not problems, (
        "Every direct crypto call site in src/ needs exactly one classified row in the crypto "
        "census, and every row needs its site. Problems:\n  " + "\n  ".join(problems)
    )


# ....................... #
# The guard must be able to fail: each failure mode, on a synthetic tree.

_SOUND_ROW: dict[str, Any] = {
    "purpose": "fingerprint",
    "algorithm": "SHA-256",
    "strength": "n/a",
    "protocol_fixed": False,
    "owner": "forze",
}


def _tree(tmp_path: Path, files: dict[str, str]) -> Path:
    src = tmp_path / "src"

    for name, body in files.items():
        target = src / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(body)

    return src


def _row(path: str, function: str, primitives: list[str], **fields: Any) -> dict[str, Any]:
    return {"path": path, "function": function, "primitives": primitives} | _SOUND_ROW | fields


def test_guard_flags_a_call_through_an_aliased_module(tmp_path: Path) -> None:
    body = "import hashlib as h\ndef key(x):\n    return h.sha256(x)\n"
    src = _tree(tmp_path, {"pkg/a.py": body})

    (problem,) = census_problems(scan_sites(src), [], census="census.toml")

    assert problem.startswith("unclassified: src/pkg/a.py :: key [hashlib.sha256]")
    assert problem.endswith("add a [[site]] row to census.toml")


def test_guard_flags_a_from_import_alias(tmp_path: Path) -> None:
    body = "from hmac import new\ndef mac(k, m):\n    return new(k, m, 'sha256')\n"
    src = _tree(tmp_path, {"a.py": body})

    assert scan_sites(src) == {("src/a.py", "mac"): {"hmac.new"}}


def test_guard_flags_a_stale_row(tmp_path: Path) -> None:
    src = _tree(tmp_path, {"a.py": "def key(x):\n    return x\n"})

    (problem,) = census_problems(
        scan_sites(src), [_row("src/a.py", "key", ["hashlib.sha256"])], census="census.toml"
    )

    assert problem == (
        "stale: src/a.py :: key [hashlib.sha256]: no crypto call is left in this function; "
        "remove or move the row in census.toml"
    )


def test_guard_flags_drifted_primitives(tmp_path: Path) -> None:
    src = _tree(tmp_path, {"a.py": "import hashlib\ndef key(x):\n    return hashlib.md5(x)\n"})

    (problem,) = census_problems(
        scan_sites(src), [_row("src/a.py", "key", ["hashlib.sha256"])], census="census.toml"
    )

    assert problem.startswith(
        "drifted: src/a.py :: key [hashlib.sha256]: the code now uses [hashlib.md5]"
    )
    assert problem.endswith("census.toml")


def test_guard_flags_an_unknown_purpose(tmp_path: Path) -> None:
    src = _tree(tmp_path, {"a.py": "import hashlib\ndef key(x):\n    return hashlib.sha256(x)\n"})
    row = _row("src/a.py", "key", ["hashlib.sha256"], purpose="cache_key")

    (problem,) = census_problems(scan_sites(src), [row], census="census.toml")

    assert problem.startswith(
        "malformed: src/a.py :: key [hashlib.sha256]: unknown purpose 'cache_key'"
    )
    assert problem.endswith("fix the row in census.toml")


def test_guard_flags_a_security_row_without_strength(tmp_path: Path) -> None:
    body = "import hmac\ndef mac(k, m):\n    return hmac.new(k, m, 'sha256')\n"
    src = _tree(tmp_path, {"a.py": body})
    row = _row("src/a.py", "mac", ["hmac.new"], purpose="mac", algorithm="HMAC-SHA256")

    (problem,) = census_problems(scan_sites(src), [row], census="census.toml")

    assert "a mac row needs a `strength`" in problem


@pytest.mark.parametrize(
    ("fields", "reason"),
    [
        ({"protocol_fixed": True}, "`protocol_fixed = true` needs the `protocol` that fixes it"),
        ({"protocol": "RFC 6238"}, "`protocol` is set but `protocol_fixed` is false"),
        ({"findings": ["weak-hash"]}, "unknown finding code(s) 'weak-hash'"),
        ({"strength": "128-bit"}, 'a fingerprint row has no strength: write `strength = "n/a"`'),
        ({"algorithm": " "}, "`algorithm` is empty"),
        ({"owner": ""}, "`owner` is empty"),
        ({"finding": []}, "unknown key `finding`"),
        ({"protocol_fixed": "no"}, "`protocol_fixed` must be a bool"),
        ({"primitives": []}, "`primitives` must list at least one primitive"),
    ],
)
def test_guard_flags_every_other_malformed_row(
    tmp_path: Path, fields: dict[str, Any], reason: str
) -> None:
    src = _tree(tmp_path, {"a.py": "import hashlib\ndef key(x):\n    return hashlib.sha256(x)\n"})
    row = _row("src/a.py", "key", ["hashlib.sha256"]) | fields

    problems = census_problems(scan_sites(src), [row], census="census.toml")

    malformed = [p for p in problems if p.startswith("malformed: src/a.py :: key")]

    assert any(reason in p for p in malformed), problems


def test_guard_flags_a_missing_field_and_a_second_row(tmp_path: Path) -> None:
    src = _tree(tmp_path, {"a.py": "import hashlib\ndef key(x):\n    return hashlib.sha256(x)\n"})
    row = _row("src/a.py", "key", ["hashlib.sha256"])
    incomplete = {k: v for k, v in row.items() if k != "owner"}

    problems = census_problems(scan_sites(src), [row, incomplete], census="census.toml")

    assert any("missing `owner`" in p for p in problems), problems
    assert any("a second row for this site" in p for p in problems), problems


def test_guard_finds_a_provider_class_by_method_shape_alone(tmp_path: Path) -> None:
    src = _tree(
        tmp_path,
        {
            "kms.py": (
                "from typing import Protocol\n"
                "class CloudKms:\n"
                "    async def generate_data_key(self, ref): ...\n"
                "    async def unwrap_data_key(self, *, wrapped, key_ref): ...\n"
                "class Signer:\n"
                "    async def sign(self, data): ...\n"
                "    async def verification_key(self): ...\n"
                "class Port(Protocol):\n"
                "    def sign(self, data): ...\n"
                "    def verification_key(self): ...\n"
            ),
            "aliased.py": (
                "import typing as t\n"
                "from typing import Protocol as Interface\n"
                "class AliasedPort(Interface):\n"
                "    def sign(self, data): ...\n"
                "    def verification_key(self): ...\n"
                "class ModulePort(t.Protocol):\n"
                "    def sign(self, data): ...\n"
                "    def verification_key(self): ...\n"
            ),
        },
    )

    assert scan_sites(src) == {
        ("src/kms.py", "CloudKms"): {"provider:KeyManagementPort"},
        ("src/kms.py", "Signer"): {"provider:SignerPort"},
    }


def test_guard_allows_test_double_only_under_the_mock_package(tmp_path: Path) -> None:
    body = "import hashlib\ndef kek(x):\n    return hashlib.sha256(x)\n"
    src = _tree(tmp_path, {"forze_mock/kms.py": body, "forze_kms/kms.py": body})
    double = {"purpose": "test_double", "findings": ["test-double"]}
    rows = [
        _row("src/forze_mock/kms.py", "kek", ["hashlib.sha256"], **double),
        _row("src/forze_kms/kms.py", "kek", ["hashlib.sha256"], **double),
    ]

    (problem,) = census_problems(scan_sites(src), rows, census="census.toml")

    assert problem.startswith("malformed: src/forze_kms/kms.py :: kek")
    assert "test_double is allowed only under src/forze_mock/" in problem


def test_guard_resolves_scopes_seams_and_skips_annotations(tmp_path: Path) -> None:
    src = _tree(
        tmp_path,
        {
            "a.py": (
                "import attrs\n"
                "import hashlib\n"
                "from cryptography.hazmat.primitives.ciphers.aead import AESGCM\n"
                "from .primitives import secure_random_bytes as rnd\n"
                "def typed(key: AESGCM) -> AESGCM:\n"
                "    x: AESGCM = key\n"
                "    return x\n"
                "@attrs.define\n"
                "class Cipher:\n"
                "    key: bytes = attrs.field(factory=lambda: hashlib.sha256(b'').digest())\n"
                "    def seal(self):\n"
                "        def nonce():\n"
                "            return rnd(12)\n"
                "        return nonce()\n"
            )
        },
    )

    assert scan_sites(src) == {
        ("src/a.py", "Cipher"): {"hashlib.sha256"},
        ("src/a.py", "Cipher.seal.nonce"): {"secure_random_bytes"},
    }


def test_guard_accepts_a_sound_census(tmp_path: Path) -> None:
    src = _tree(tmp_path, {"a.py": "import hashlib\ndef key(x):\n    return hashlib.sha256(x)\n"})

    assert census_problems(scan_sites(src), [_row("src/a.py", "key", ["hashlib.sha256"])]) == []
