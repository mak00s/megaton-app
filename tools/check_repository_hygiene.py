"""Reject known private identifiers and high-confidence secrets.

Default mode checks tracked and nonignored untracked files. ``--staged`` checks
the actual index blobs, not their working copies. ``--history`` also
checks objects reachable from any ref or an explicit ``--history-oid``: file
versions, paths, commit messages, author/committer identities and tags.
``--text-file`` checks the contents of explicit draft files. Findings
show their location by default. Use ``--summary-only`` for the outcome only.

Each denylist set stores HMAC-SHA256 values for one private key. A plain hash
of a short word could be recovered by brute force in well under a second.
The key comes from ``REPOSITORY_HYGIENE_KEY`` (CI secret), from the file named
by ``REPOSITORY_HYGIENE_KEY_FILE``, or from
``~/.config/megaton-app/repository-hygiene.key``. Without the key the
identifier checks cannot run; secret-pattern checks need no key.
"""

from __future__ import annotations

import argparse
import hashlib
import hmac
import os
import re
import subprocess
import sys
from pathlib import Path
from typing import Callable


KEY_ENV = "REPOSITORY_HYGIENE_KEY"
KEY_FILE_ENV = "REPOSITORY_HYGIENE_KEY_FILE"
EXPECT_SET_ENV = "REPOSITORY_HYGIENE_EXPECT_SET"
DEFAULT_KEY_FILE = Path.home() / ".config" / "megaton-app" / "repository-hygiene.key"
# Detects a wrong or truncated key, which would otherwise pass everything.
KEY_CHECK_TEXT = "megaton-app repository hygiene key check"
MAX_HISTORY_BLOB_BYTES = 5 * 1024 * 1024
OID_RE = re.compile(r"(?:[0-9a-f]{40}|[0-9a-f]{64})")

# HMAC-SHA256 values of the fixed key check and the casefolded identifiers.
# BEGIN HYGIENE DENYLIST DATA
DENYLISTS = {'ci': {'key_check': 'c6b07bbaf66184c8ca99d53ae917ea162f9361caa9872bd8d4c22810062d49d8',
        'list_version': '2026-12-18.1',
        'retiring': False,
        'tokens': ['192b8ebdb69a93219cf470468e66f9c6230d7dc4c1466399a8fa2937e3b6c12b',
                   '21c17e54a287919f636bd9879d059425433af84edc6cccc08c835ab430c4bf74',
                   '3648c3fcc4083b0e573ab2e9478ccb8c518d8237f53fe0381006eec568edc53a',
                   '3bb75117c8c281b7bcef416f5e3a642445442a317563cda978954dc3dcea6f8b',
                   '3faa1292d297952b6e53636b291c44a7e743693134e41786e0de0a2350dd3db5',
                   '57f9bdebde4d9a3552dede777d6acbf3e8888aa337a10383900329aa6d081a83',
                   '5b015173c6d3faf3b28e5105d1b91eeb3a802c483323f6a28d1e94a4c92dcdf6',
                   '6c4a0c200e184f5f9bccd05da185cbe495ee346a58353b51835ada1b735d402a',
                   '70af793b7d8b3189956bf26ff5ea92b8ffaa411fcb7d8c312f84963e9ed35f49',
                   '717dcafdf6916ba766d41da323e00294799421a500aa4258d4715d6ccd7d51f1',
                   '755795f1288966e9ab0369bec0c8c2f6da7075d746ed8c252ac890bdc129a9d8',
                   '77014e75ed01a5412f6f93e1a32f69b0785291a93b1159284e1644d26e633ff0',
                   '7e30f4793d3f703ae7bea0daa1ca10002e455b31b2a80289282de1a574030ef1',
                   '830391de8030f3bdb641b4995f5c6959f20a2d63574fd334df7d8cd55922c570',
                   '8c72910f203fb57fb980149c9cf2ab5ae3295b662f88bc0912f956483e6752f8',
                   '8eddbd87e4d5f648016ea4e205db66d81bc78b83d2441d4476be96ad4f372701',
                   '92cfda36dce601cbbda8681f426c72d375a39cc26e6d8acb3aed9f31ba01301c',
                   '9a46c66c4af89c5ce9b28a6a836b10269dea9d6312a6686f103ed0d4dfd98fea',
                   '9e6053c965f022149c8a0492103319544e88bfb1be351c9e65771592bafff27a',
                   'aab45cbdc86927f90be6d9aa14e771f4dadef58c4f00d64f8ffaba028442fb27',
                   'b59dfae00c8039081073c98dd5d85cc61af5002ad9f9499e6029de91a0fc9b0d',
                   'bed3a7b05bb02dbaa655048024b7cce92dfd641f25bd60ce33ec8602de95f4e5',
                   'd11e7434fadff4244369448d1ce1b816f07acf2216ea805590dfaf9a099ef460',
                   'd960066f1e068173efb9b6045d805396f169a0e152854f46422fbcdcc4a29abe',
                   'e372416e8d022eab21ada3c931c93e6ac2b8f33cefebdd9bd592452d6366f46f',
                   'e8103c17d89b958d8f352424d15138eb1cf81ea7dc6633cdd43315a374e304ff',
                   'e94741856cd6507ebc4f17336997b8c41878983f9d0be53d2beea179a614a689',
                   'f58af9b77c43afc7b4f1007c92b54310c5c5a0d2dbe952969a55227c762c26d0',
                   'f7e6ae85e568a1be19f4ffa44100e17c1d3284be9983073ec68e0ccdbd69b80e']},
 'dev-a': {'key_check': '8b2824cf1ec4173fa31a8765eaf38af3c7357b4a97afe23358a362d1200c2021',
           'list_version': '2026-12-18.1',
           'retiring': False,
           'tokens': ['07f2d08dace3d56a31cdfbfb3899038d624a6951b2aa1e225b0ed0a1c899c89c',
                      '1739a4442fee2d5eb218ae2cb5e72771d638f3eb64ab2c98ebe7d6ad68b80651',
                      '25eb145c915af40aa862be9b85be30282f4734a95b26d33684e606fa801b9f91',
                      '351bca95983ff719675ddcea879566f15efe0c8395ee2d9caaf543bd8873ad17',
                      '3728beca3949b7bb81b96f37399d53c9d5149ff1f343b0dd6cccd06fab6d7e1f',
                      '3918373a4c13b1581536220abe78cc3a6908b3b3f080f249b7d94e6d5068ba62',
                      '483f51ac7277a132115ab9c6652b9bc8946050cd5ca7febb992738be310c9fec',
                      '4dd66718a11ffaf910057ba7c74a4983c1faf95edd47f482cbd2aa5eb66a00bd',
                      '50b4e3fe857623cf1491413125bcf2c69d28a82f3c5e6e2bf2059d8d19ae41e1',
                      '59307d90ef37fff8e6b7d42dc2575d8a4407e60a4100a7312cdb00f0cf7a7f06',
                      '732c83e096a1fe88a74c31d96a185e83d5195fb5354bef071e949475dd5fd1be',
                      '767359cf605341ae5a7541ef80f6553b585b1313f9b2cea331be797030ecb760',
                      '7d3dbe57e625ad0f9352af2dbace51c7ba31b8f27925919567a6710986534d9c',
                      '7ee814a98edfa1a0dd13435e99a0542e21b22e141d92a5e97e7fb49e2b6e96e6',
                      '80c91b032718e747e91d65c1d1091dd2edf210271ebd9751420f8b30d07ba52b',
                      '85c6bbd5693ee536b0f188b919a5365586b80b41e7e19934aad762e2b4359323',
                      '8b0df0b0787a9fbeb4ed82832ec650ff4e457e7364f80cb12b685de8c562f964',
                      '937e90a088e635d160c0047e1b9a72e441fbfb7b71c63fddda4e603ad13c84fb',
                      '9cb485f30f79871f6a43f13807664392b78bda4c4b9ed5bb43ea5d5321a6b048',
                      'a9c0c5fa7dc01d1c75cfeb2fbf49bd9abe683191d445f9af2c0e5cd68ad9832f',
                      'ac21cf75e1b6eba86aa29aff756af1f1a69f4e4a32fe9eca901a8b9f7e1986b8',
                      'ac8c9d6c2a197140e8fe1456469c89d040b73739740e3330d0d4fe0fe5858ad4',
                      'c9158ed2e3b72dbea6e5693bc7a5cf300c6ea9d87b9749c8409c1b1e41d81443',
                      'd2fa72f1060b9dc057973c249bc807baf95f81a0da7762465e4c76d8f6200b85',
                      'daa2bcb053492304baafab7d82697d31ab246e0d95c88f509588f2674a5c71ec',
                      'e081bc30a0dab6e3f7e23c556862a3e372b1758f55b6664816c2fda3793bf81a',
                      'e76d83232b8c6e0c30edd0ac4f9e3edc58cf641efa3bb0856cfe44205ca1695e',
                      'ecfa7fa4c7d0f7ffdf7a934ea1d32225901ce9309e9c3ab95b02216a0d7e5c68',
                      'f604c3517f1c25405bc1115a9e9a82c7b4f8ccead474652912f71cedcea79f2c']},
 'dev-b': {'key_check': '779bcc27dbc91a422dccf955d59ff514e4ad15c5491fe1cd2f3f52b778796d4a',
           'list_version': '2026-12-18.1',
           'retiring': False,
           'tokens': ['0c39d4e4a2f16b85cd311465fa9f734adb084468637843d7af5e4dac69a9d36a',
                      '165b6030f569fb8e9dc734e7c1bc69382d550a14de5e793e4d2ea9c422eaa94e',
                      '196c42a34f882c47b4804ee93029e0a669bf773e7dd1f7de8483f0179c793afb',
                      '1ef7a78afe55ceeed381242013ad3406ec59887a1b826ae300d89481d3bd1ca2',
                      '2369e56d6e9fc225cd90c2a83f86ea70eab08089e17d43b203b8489b0c4d4fa6',
                      '239bccfc9671448cf58b962c6ec3e1b468f256846843eb1fd52d4436a3ac914d',
                      '28ec1362926757ad1b3937f9a63dbee92af531bf57f576b568d3da6c8b1d8b28',
                      '36eca6299a89b7425d919026b15176ce4abe66e174d139e2e2dba112fb7f6339',
                      '399ae99c5967dc31c85113852b083f6c3d5322cf113d574b05fef73fc3d9a032',
                      '45c73a89d98365dbc36e535399210d222a5d99423df0674c3d6df498d4652db7',
                      '4ae99d2049729e5113b2d0bcd35e3e64115fb6a1adb07f701896bf2e088caa9e',
                      '5a2e0522b97fee012b9f955d0607516a9667e12b783a41347ada02829850cca4',
                      '68cf628a9f62cd633549989ad06715573c4d81ee9bb5b672a18cc83b8d064acc',
                      '77a40047e5bcab672d26105a2a1fbae2a085bf7028f6ec37660bfd3095149dc2',
                      '79ab53dc437650da9f512bd920d2f750c2a3401e6517f634c1f3475764c3d394',
                      '7b479f0c08522ae14126ed843fad825f5d83f3c5b8c43530b497a6f8be7553e8',
                      '8d82bf1dfaf0e3785f16990637ceead6b767051d053e3be699eb5cf631d1120a',
                      '90cc4ec77dfcffebae375fbfb0837a9ea5aae2edb1fb007e4bc0a5c8fbf17b7b',
                      '940d5e2026bba9ea4119c20f7f2a01aa0057b108b02be736a05be7487fac45b3',
                      'a60b17cd13f10ec290af1b11232c81f31766fce6ec4a28b3a724c2324f175f81',
                      'b31f4da4a1b78f5cee4358313038c5a1738032632befdf5337ad89b9fdc80b54',
                      'b35a9789c9f060f5fb7242630e2f8daad4be9af43b3b3fccfdf0502b3284a3d4',
                      'b5ca325db4f92f3e1573893a8ba9b174f83dcc910e467dcea5152453d847522c',
                      'b91e4ad79820e45ca91a54f95436f4eb4b15b0f7167ea6f7d7ada44b3d91880e',
                      'bac25082ae0a69112f4fe170b6934532a909195ae9402e737cb4d1b6a54dc81f',
                      'd74973f9a33d19f5b9b41e7b007a0e4f79aaaad01882700da975eb98a5086c2d',
                      'e4019a46408bbf933aedac1f57c5777ce3eab76a9010b80f70a380c8bd098691',
                      'f37bde99a19637bc64305daa345c97b112bda20b553f3eb61d60dbffe6c39ad7',
                      'f817611a914e63c48c971febac7da975fc66147b6d06b400577cce412614147d']},
 'legacy': {'key_check': '710186edca67cc8a71d72d9b22496e2300ec8f89810b945946f252216cbef530',
            'list_version': None,
            'retiring': True,
            'tokens': ['00d683982472ee75220d269c9b335bf5c001fc3c5e15571fe17aaed95d45e987',
                       '1528aa0e824fa768b195dcc734cd164faa3c32456de27c4dcb825a4878096a84',
                       '19b13b141b9edc9832efc1e0912dad383367227e7fb33f744dfc9d54bc682ba3',
                       '1ebf8127ef4680d2f27ca80c0fde7121bc41e6051d68f86f6bccbc029c19c644',
                       '2101e814485d3b3c1dbb4f4601391b42757a26c1d6cb7951ee3d1e777b10988f',
                       '3ab2d2a1a490114e2339dbe38b6b3704cf49bae8c8553ab0bd2300618b8a623f',
                       '3bb46605b859593c14f6c1c37fb7ad3db32e4591eef1def69d4130021faa7870',
                       '5420cec1ed3ef3b6e6f37a79cb0e09247e8f1cc4386c6f7367eb2b672581e998',
                       '589e5144d0ed96a2dedbe31dc51b2587686f21f5a1a9dac9a6a1643acc39090e',
                       '62150a034a779f2c70cc76dda251f7b04cbae96cdbb32fde70eae3c92206974a',
                       '6c440357dffda95efeeeee37d82b343f4198f22198c98b7e9d277985c43959f5',
                       '79fa4688e897f2e81ecb78bf206d72e49b395cb2ef2ac984ca758d1c72744ea8',
                       '865e5ab005880c48766220707df4f29418a91aeb827ec54d8f4aa4824222729f',
                       '8b744091617a4c046e948facc19d54546873160264c72d2aeb004b9475e36cc9',
                       '90281e39ac25d5a5677a713bab2b424a0c595624d646477205c4e079b9c76ef7',
                       '91eefd5f4a271f59d8604d6fcd1ef04a27d428fea1434935acc47dbda1c2c715',
                       'b4e33dda23edc7ee446c8edbc0bf2075dc6fcaff1e85cdd76882198a747ee7d2',
                       'b9da3bc8cd7e3c097bff96362199b5cf8c43befd9801e7b10ea4aebe2ba51b32',
                       'be5bf96ef518305eb8f982f9aecb2fb5cd221f91593f958c6949a04348d5a6be',
                       'c35c70fcf730603961909c4887823a7876c9250e4e7dd7d80e0e41785dff5d67',
                       'ca1d7a07ce1024a686ba27bd52495507f648c306999d0ca40368607a3f9145fc',
                       'd55ca91acf87c0505d7b9165d00193c95f43b84abefe988e42971335c1266cb5',
                       'd93153c8003b57d92966c71be519341282fcb1f0b23dad07db0e9fac4900ca48',
                       'da82f67d16b70bee1848a9700366c17c86c7717ea9e243dd82cc88d23b79835e',
                       'e494bbf0186952d348d31357324db8b81fa95009ccc45cc30952600dbc091942',
                       'e5714b410246a2583179812f3f4256a04ad55b1ad27a554de84892ffa91c9d2e',
                       'efd97f27326eca900b97ac246db8e06d62d02cd4505d215b243955e4ecedc031',
                       'f2bd9d1d446ba94b77e8e041119078d0ae9a2df58d25faaa081f458a969b2dff',
                       'f34c3acbc20cccb8b236d7d2b2ee8ddc31759f51fe2157a76cc31f5868057b93']}}
# END HYGIENE DENYLIST DATA

TOKEN_RE = re.compile(r"[\w@.-]+", re.UNICODE)
SEPARATOR_RE = re.compile(r"([._@-])")
SECRET_PATTERNS = {
    "Google API key": re.compile(r"AIza[0-9A-Za-z_-]{30,}"),
    "GitHub token": re.compile(r"(?:github_pat_|ghp_)[0-9A-Za-z_]{20,}"),
    "Slack token": re.compile(r"xox[baprs]-[0-9A-Za-z-]{10,}"),
    "OpenAI-style key": re.compile(r"sk-[0-9A-Za-z]{30,}"),
    "private key": re.compile(
        r"-----BEGIN (?:RSA |EC |OPENSSH )?PRIVATE KEY-----[\s\S]{100,}?"
        r"-----END (?:RSA |EC |OPENSSH )?PRIVATE KEY-----"
    ),
}

_TOKEN_CACHE: dict[str, bool] = {}
_KEY: bytes | None = None
_ACTIVE_TOKEN_MACS: frozenset[str] = frozenset()


def _normalize_identifier(identifier: str) -> str:
    return identifier.casefold()


def _identifier_candidates(text: str):
    return (match[0] for match in TOKEN_RE.finditer(text))


def _token_mac(token: str, key: bytes | None = None) -> str:
    key = _KEY if key is None else key
    if key is None:
        raise RuntimeError("hygiene key is not loaded")
    return hmac.new(key, _normalize_identifier(token).encode(), hashlib.sha256).hexdigest()


def _read_key_file(path: Path) -> bytes:
    return path.read_text(encoding="utf-8").strip().encode()


def load_key() -> bytes | None:
    """Return the key from the environment or a key file; None when absent."""
    value = os.environ.get(KEY_ENV, "").strip()
    if not value:
        path = Path(os.environ.get(KEY_FILE_ENV, "") or DEFAULT_KEY_FILE).expanduser()
        try:
            return _read_key_file(path) or None
        except OSError:
            return None
    return value.encode() if value else None


def _matches_forbidden(token: str, key: bytes, macs: frozenset[str]) -> bool:
    """Match the token or any contiguous run of its ``. _ @ -`` separated parts.

    A denylisted word must also be caught inside compounds such as
    ``<word>-analysis``, ``PR-<WORD>`` or ``.env.<word>``, and a denylisted
    domain inside a longer host name. Parts that are merely adjacent to other
    letters or digits (``elapsedMs``) are not split, which avoids false hits.
    """
    pieces = SEPARATOR_RE.split(token)
    words = range(0, len(pieces), 2)
    for start in words:
        if not pieces[start]:
            continue
        for end in words:
            if end < start or not pieces[end]:
                continue
            if _token_mac("".join(pieces[start:end + 1]), key) in macs:
                return True
    return False


def _is_forbidden(token: str) -> bool:
    if _KEY is None:
        return False
    if token not in _TOKEN_CACHE:
        _TOKEN_CACHE[token] = _matches_forbidden(token, _KEY, _ACTIVE_TOKEN_MACS)
    return _TOKEN_CACHE[token]


def _has_forbidden(text: str, *, match_token: Callable[[str], bool] | None = None) -> bool:
    if match_token is None:
        if _KEY is None:
            return False
        match_token = _is_forbidden
    return any(match_token(token) for token in _identifier_candidates(text))


def _identifier_round_trips(identifier: str, key: bytes, mac: str) -> bool:
    macs = frozenset({mac})

    def match_token(token: str) -> bool:
        return _matches_forbidden(token, key, macs)

    spellings = dict.fromkeys((identifier, identifier.casefold(), identifier.lower(), identifier.upper()))
    return all(
        _has_forbidden(text, match_token=match_token)
        for spelling in spellings
        for text in (spelling, f"before {spelling} after")
    )


def _git_env() -> dict[str, str]:
    env = {name: value for name, value in os.environ.items() if name not in (KEY_ENV, KEY_FILE_ENV)}
    env["GIT_NO_REPLACE_OBJECTS"] = "1"
    env["GIT_NO_LAZY_FETCH"] = "1"
    return env


def _git_output(*args: str) -> bytes:
    return subprocess.check_output(["git", *args], stderr=subprocess.PIPE, env=_git_env())


def _git(*args: str) -> str:
    return _git_output(*args).decode("utf-8", errors="replace")


def _check_text(path: str, text: str) -> list[str]:
    private_path = _has_forbidden(path)
    label = "<redacted path>" if private_path else path
    findings = [f"{label}: forbidden path"] if private_path else []
    findings.extend(_check_text_contents(label, text))
    return findings


def _check_text_contents(label: str, text: str) -> list[str]:
    findings: list[str] = []
    for line_number, line in enumerate(text.splitlines(), 1):
        if _has_forbidden(line):
            findings.append(f"{label}:{line_number}: forbidden private identifier")
    for name, pattern in SECRET_PATTERNS.items():
        if pattern.search(text):
            findings.append(f"{label}: possible {name}")
    return findings


def check_tracked_files(*, include_untracked: bool = False) -> list[str]:
    findings: list[str] = []
    args = ["ls-files", "--cached", "-z"]
    if include_untracked:
        args.extend(["--others", "--exclude-standard"])
    for value in dict.fromkeys(_git_output(*args).split(b"\0")):
        if not value:
            continue
        path = Path(value.decode())
        try:
            text = path.read_text(encoding="utf-8")
        except (UnicodeDecodeError, OSError):
            findings.extend(_check_text(path.as_posix(), ""))
            continue
        findings.extend(_check_text(path.as_posix(), text))
    return findings


def check_index() -> list[str]:
    """Inspect every index entry, including staged additions hidden by clean copies."""
    findings = []
    for entry in _git_output("ls-files", "--stage", "-z").split(b"\0"):
        if not entry:
            continue
        metadata, raw_path = entry.split(b"\t", 1)
        mode, oid, stage = metadata.decode("ascii").split()
        if stage != "0":
            findings.append("Unmerged index entry; resolve before committing.")
            continue
        if mode == "160000":
            findings.extend(_check_text(raw_path.decode(), ""))
            continue
        blob = _git_output("cat-file", "blob", oid)
        findings.extend(_check_text(raw_path.decode(), blob.decode("utf-8", errors="replace")))
    return findings


class HistoryScanError(ValueError):
    """A reachable object could not be inspected."""


def _tree_has_private_path(data: bytes, oid_width: int) -> bool:
    # rev-list prints one path per object. Every tree entry matters even when
    # another path points to the same blob or subtree.
    offset = 0
    while offset < len(data):
        mode_end = data.index(b" ", offset)
        name_end = data.index(b"\0", mode_end + 1)
        if _has_forbidden(data[mode_end + 1:name_end].decode("utf-8", errors="replace")):
            return True
        offset = name_end + 1 + oid_width
    return False


def _check_history_objects(extra_oids: list[str], named_tags: set[str]) -> list[str]:
    objects = _git("rev-list", "--objects", "--all", *extra_oids, "--")
    findings: list[str] = []
    with subprocess.Popen(
        ["git", "cat-file", "--batch"], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL, env=_git_env(),
    ) as batch:
        assert batch.stdin is not None and batch.stdout is not None
        try:
            for entry in objects.split("\n"):
                if not entry:
                    continue
                oid, _, path = entry.partition(" ")
                if not OID_RE.fullmatch(oid):
                    raise HistoryScanError("invalid object ID in history")
                batch.stdin.write(f"{oid}\n".encode("ascii"))
                batch.stdin.flush()
                header = batch.stdout.readline().split()
                if len(header) != 3 or header[0] != oid.encode("ascii"):
                    raise HistoryScanError(f"cannot read history object {oid}")
                _, kind, size_field = header
                size = int(size_field)
                label = "<redacted path>" if _has_forbidden(path) else path or f"blob {oid}"
                if kind == b"blob" and size > MAX_HISTORY_BLOB_BYTES:
                    raise HistoryScanError(
                        f"{label}: cannot inspect history blob {oid} "
                        f"({size} bytes exceeds {MAX_HISTORY_BLOB_BYTES} byte limit)"
                    )
                data = batch.stdout.read(size)
                if len(data) != size or batch.stdout.read(1) != b"\n":
                    raise HistoryScanError(f"incomplete history object {oid}")
                if kind == b"blob":
                    text = data.decode("utf-8", errors="replace")
                    if _has_forbidden(text):
                        findings.append(f"{label}: forbidden private identifier in file history")
                    for name, pattern in SECRET_PATTERNS.items():
                        if pattern.search(text):
                            findings.append(f"{label}: possible {name} in a past file version")
                elif kind == b"tree" and _tree_has_private_path(data, len(oid) // 2):
                    findings.append(f"tree {oid[:12]}: <redacted path>: forbidden path in file history")
                elif kind == b"tag" and oid not in named_tags:
                    tag_details = data.decode("utf-8", errors="replace").partition("\ntag ")[2]
                    if _has_forbidden(tag_details):
                        findings.append(f"tag object {oid[:12]}: forbidden identifier in tag")
        except BaseException:
            batch.kill()
            raise
        batch.stdin.close()
        if batch.wait() != 0:
            raise HistoryScanError("cannot read history objects")
    return findings


def check_history(extra_oids: list[str]) -> list[str]:
    """Check objects reachable from refs and any explicitly supplied OIDs."""
    findings: list[str] = []
    marker = "\x1e"
    log = _git("log", "--all", "--no-patch", "--no-ext-diff", "--no-textconv",
               f"--format={marker}%H%n%an <%ae>%n%cn <%ce>%n%B", *extra_oids, "--")
    for entry in log.split(marker)[1:]:
        commit, author, committer, *message = entry.split("\n")
        if _has_forbidden(author) or _has_forbidden(committer):
            findings.append(f"{commit[:12]}: forbidden identifier in author/committer identity")
        if _has_forbidden("\n".join(message)):
            findings.append(f"{commit[:12]}: forbidden identifier in commit message")

    tags = _git("for-each-ref", "refs/tags",
                f"--format={marker}%(objectname)%00%(refname:short)%00%(taggername) %(taggeremail)%00%(contents)")
    named_tags: set[str] = set()
    for entry in tags.split(marker)[1:]:
        oid, name, tagger, contents = entry.split("\0", 3)
        named_tags.add(oid)
        if _has_forbidden(name) or _has_forbidden(tagger) or _has_forbidden(contents):
            label = "<redacted>" if _has_forbidden(name) else name
            findings.append(f"tag {label}: forbidden identifier in tag")

    findings.extend(_check_history_objects(extra_oids, named_tags))
    return findings


def _report_incomplete(reason: str, *, summary_only: bool) -> int:
    if summary_only:
        print("Repository hygiene check failed.")
    else:
        print(f"Repository hygiene check failed:\n- {reason}")
    return 1


def _run_checks(args: argparse.Namespace) -> int:
    global _KEY, _ACTIVE_TOKEN_MACS
    _TOKEN_CACHE.clear()
    _KEY = None
    _ACTIVE_TOKEN_MACS = frozenset()
    if not DENYLISTS:
        return _report_incomplete("no denylist sets configured", summary_only=args.summary_only)
    active_versions: set[str] = set()
    key_checks: set[str] = set()
    for name, denylist in DENYLISTS.items():
        if not denylist["tokens"]:
            return _report_incomplete(f"denylist set {name} is empty", summary_only=args.summary_only)
        version = denylist.get("list_version")
        if not (name == "legacy" and denylist.get("retiring") and version is None):
            if not isinstance(version, str) or not version:
                return _report_incomplete(f"denylist set {name} has no list version",
                                          summary_only=args.summary_only)
            if not denylist.get("retiring"):
                active_versions.add(version)
        if denylist["key_check"] in key_checks:
            return _report_incomplete("denylist sets have duplicate key-check MACs",
                                      summary_only=args.summary_only)
        key_checks.add(denylist["key_check"])
    if len(active_versions) > 1:
        return _report_incomplete("active denylist sets have different list versions",
                                  summary_only=args.summary_only)
    if args.list_denylist_sets:
        for name, denylist in sorted(DENYLISTS.items()):
            status = "retiring" if denylist.get("retiring") else "active"
            print(f"{name}: {len(denylist['tokens'])}; list version {denylist.get('list_version') or 'unversioned'}; {status}")
        return 0

    expected = args.expect_set
    if expected is None:
        expected = os.environ.get(EXPECT_SET_ENV) or None
    if args.summary_only and not expected:
        return _report_incomplete("--summary-only requires an expected denylist set", summary_only=True)

    key = load_key()
    coverage = "secrets only"
    if key is None:
        if expected is not None or not args.allow_missing_key:
            return _report_incomplete(
                f"denylist key not found; set {KEY_ENV} or {KEY_FILE_ENV}, "
                "or pass --allow-missing-key to run secret-pattern checks only",
                summary_only=args.summary_only,
            )
        if not args.summary_only:
            print("Denylist key unavailable: private-identifier checks SKIPPED; secret patterns only")
    else:
        key_check = _token_mac(KEY_CHECK_TEXT, key)
        matches = [
            name for name, denylist in DENYLISTS.items()
            if hmac.compare_digest(key_check, denylist["key_check"])
        ]
        name = matches[0] if matches else None
        if (name is None
                or (expected is not None and name != expected)
                or (DENYLISTS[name].get("retiring") and (expected is not None or not args.allow_retiring_set))):
            return _report_incomplete("denylist key does not match this repository's denylist",
                                      summary_only=args.summary_only)
        _KEY = key
        _ACTIVE_TOKEN_MACS = frozenset(DENYLISTS[name]["tokens"])
        version = DENYLISTS[name].get("list_version") or "unversioned"
        coverage = f"identifiers and secrets; denylist set {name}; list version {version}"
    history = []
    if args.history:
        if _git("rev-parse", "--is-shallow-repository").strip() == "true":
            return _report_incomplete("--history requires a full clone (fetch-depth: 0)",
                                      summary_only=args.summary_only)
        history = check_history(args.history_oid)
    if args.text_file:
        findings = []
        scope = "specified text files"
        for number, path in enumerate(args.text_file, 1):
            try:
                contents = Path(path).read_text(encoding="utf-8")
            except (OSError, UnicodeError):
                return _report_incomplete(f"cannot read text file {number}", summary_only=args.summary_only)
            findings.extend(_check_text_contents(f"text file {number}", contents))
    else:
        scope = "index" if args.staged else "working tree (tracked and nonignored untracked files)"
        findings = check_index() if args.staged else check_tracked_files(include_untracked=True)
        findings.extend(history)
        if args.history:
            scope += " and full history"

    if findings:
        if args.summary_only:
            print("Repository hygiene check failed.")
        else:
            print("Repository hygiene check failed:")
            print("\n".join(f"- {finding}" for finding in findings))
        return 1
    if args.summary_only:
        print("Repository hygiene check passed.")
        return 0
    print(f"Repository hygiene check passed ({scope}; {coverage})")
    return 0


class _PublicArgumentParser(argparse.ArgumentParser):
    def error(self, message: str) -> None:
        self.exit(2, "Invalid arguments. See --help.\n")


def main(argv: list[str] | None = None) -> int:
    parser = _PublicArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--staged", action="store_true", help="check actual index blobs before commit")
    parser.add_argument(
        "--text-file", action="append", metavar="PATH", help="check draft contents without scanning the repository",
    )
    parser.add_argument(
        "--history-oid", action="append", default=[], metavar="OID",
        help="include objects reachable from this full object ID in the history scan",
    )
    parser.add_argument(
        "--history",
        action="store_true",
        help="also check all commits, identities, messages and tags (needs a full clone)",
    )
    parser.add_argument(
        "--expect-set", metavar="NAME",
        help=f"require this denylist set (overrides {EXPECT_SET_ENV})",
    )
    parser.add_argument(
        "--allow-retiring-set", action="store_true",
        help="allow a retiring set when no specific set is expected",
    )
    parser.add_argument(
        "--allow-missing-key",
        action="store_true",
        help="run only the secret-pattern checks when the denylist key is unavailable",
    )
    output_options = parser.add_mutually_exclusive_group()
    output_options.add_argument(
        "--summary-only",
        action="store_true",
        help="report only the scan outcome",
    )
    output_options.add_argument(
        "--list-denylist-sets",
        action="store_true",
        help="list set names, counts, versions and retirement status without loading a key",
    )
    args = parser.parse_args(argv)
    try:
        if args.text_file and (args.staged or args.history or args.list_denylist_sets):
            return _report_incomplete("--text-file cannot be combined with index, history or list scans",
                                      summary_only=args.summary_only)
        if args.history_oid and (
            not args.history or any(not OID_RE.fullmatch(oid) for oid in args.history_oid)
        ):
            return _report_incomplete("--history-oid requires --history and full object IDs",
                                      summary_only=args.summary_only)
        return _run_checks(args)
    except HistoryScanError as error:
        return _report_incomplete(str(error), summary_only=args.summary_only)
    except (Exception, KeyboardInterrupt) as error:
        if args.summary_only:
            return _report_incomplete("", summary_only=True)
        if isinstance(error, subprocess.CalledProcessError) and error.stderr:
            sys.stderr.write(error.stderr.decode("utf-8", errors="replace"))
        raise


if __name__ == "__main__":
    raise SystemExit(main())
