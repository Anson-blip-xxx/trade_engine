"""Whole-frame goldens captured before the bounded CPU-only refactor.

No I/O or market authority: deterministic histories exercise all six retained
feature versions, including representation-preserving raw input/evidence.
"""

from copy import deepcopy
from decimal import Decimal
from types import SimpleNamespace

import pytest

from services import v2_s3_candles as module
from v2_core.evidence import canonical, digest

VERSIONS = tuple(f"s3-closed-1m-v{index}" for index in range(1, 7))
SCENES = ("flat_zero", "up", "down", "tiny", "text_types", "partial_unicode")


def scene(name):
    observed = 864000000 + (7 * 60000 if name == "partial_unicode" else 0)
    bars = []
    for index in range(1440):
        chronological = 1439 - index
        units = 10000 + chronological + chronological % 7
        if name == "down":
            units = 30000 - chronological - chronological % 7
        scale = Decimal("0.00000001") if name == "tiny" else Decimal("0.01")
        close, opened = Decimal(units) * scale, Decimal(units - 2) * scale
        volume = 10 + chronological % 9
        bar = {
            "t": observed - (index + 1) * 60000,
            "o": str(opened),
            "h": str(close + 3 * scale),
            "l": str(opened - 3 * scale),
            "c": str(close),
            "v": str(volume),
            "tbv": str(volume // 2),
        }
        if name in {"flat_zero", "text_types"}:
            for key in ("o", "h", "l", "c"):
                bar[key] = "100"
            bar.update(v="0", tbv="0")
        if name == "text_types":
            text = (100, "100", "100.00", "1E+2")[index % 4]
            bar.update(o=text, h=text, l=text, c=text)
            bar["v"] = (10, "10", "10.00", "1E+1")[index % 4]
        bars.append(bar)
    candles = {"BTCUSDT": bars}
    if name == "partial_unicode":
        candles = {"牛来USDT": bars, "ETHUSDT": deepcopy(bars)}
    return {
        "source": "BINANCE_FUTURES",
        "environment": "SANDBOX",
        "interval": "1m",
        "closed_at": observed,
        "candles": candles,
    }


# Captured before editing services/v2_s3_candles.py, identical to its version at
# 00a05cd3574c4fdee268ce5a35c2583f46d962da. Each entry freezes the whole canonical
# UTF-8 frame's byte length and SHA-256, not only selected indicator values.
GOLDEN = {
    ("flat_zero", "s3-closed-1m-v1"): (
        20464,
        "ff29c0c662a41490b082bae131fda8807ab49a7462a42c0b4e3ab57b10fdfe03",
    ),
    ("flat_zero", "s3-closed-1m-v2"): (
        20408,
        "6d987bec2a4d2cceaa7bb87be478327a7a23b39d2bb0b390980090fc6eaadcf0",
    ),
    ("flat_zero", "s3-closed-1m-v3"): (
        20769,
        "bb90c6eba8bdf344f80027c4c25a396b6fae676955772001d6dbef7437b98227",
    ),
    ("flat_zero", "s3-closed-1m-v4"): (
        20963,
        "e20f91e7eeb4cd8485590141ca486bf0a5a00410c7d155ceed16feb931c61092",
    ),
    ("flat_zero", "s3-closed-1m-v5"): (
        21505,
        "6dc7a49517a8bc196267b473671ff51453cce844e27708124f4ef2c00d1f8106",
    ),
    ("flat_zero", "s3-closed-1m-v6"): (
        23247,
        "29e24d9202b5ae8b84a0f2a7943f8bf951caa4e5a7c4211817bef035b1ca5efb",
    ),
    ("up", "s3-closed-1m-v1"): (
        23950,
        "40661de6af2fca98a6dd039269bcf6a5b3161828f16f80fb968d2e677597cd87",
    ),
    ("up", "s3-closed-1m-v2"): (
        24122,
        "1fc805905f43a0f54b5f6d6ee896cbe747e7337ab4635bd2ff1fa237fc555016",
    ),
    ("up", "s3-closed-1m-v3"): (
        24483,
        "789bfb0042cdfa5e3be29b1384451cff798867461fa597739991eeda6b789cf3",
    ),
    ("up", "s3-closed-1m-v4"): (
        24752,
        "14e8ace81c4257939871edf8cf30a5144bb3b6b6c7ab4718a274d6569b67a34b",
    ),
    ("up", "s3-closed-1m-v5"): (
        25474,
        "27b9c9d420afa99f7c14ceaf8bcdab3db3f73973a44dcb0b26987f601af5ff87",
    ),
    ("up", "s3-closed-1m-v6"): (
        27448,
        "f555d34ed7d523c619fc6e31a1f042fdd53cfbe13cf2c99f25baeacbf26b7f1d",
    ),
    ("down", "s3-closed-1m-v1"): (
        23932,
        "ee65414f772c129c0012921ebf555cd66fe8678c6031c523d2dd3f8f34b2bf21",
    ),
    ("down", "s3-closed-1m-v2"): (
        24062,
        "4704609c4048af38af051e6d4a9f9f5025472dad31f3bcf72e8a8880ee182d41",
    ),
    ("down", "s3-closed-1m-v3"): (
        24423,
        "5b39a3aeaebc439edb46276039c82364cee8179097d8048aa78b7d40d3fe656b",
    ),
    ("down", "s3-closed-1m-v4"): (
        24690,
        "4d20928b6e3ee645ac1c446a2790d850f9412a90b13106a29f09826f1a4076fd",
    ),
    ("down", "s3-closed-1m-v5"): (
        25352,
        "2e675c68adcaee78e8efa8ded71255d9c34fd2022ec6c41296188f3e290d13a3",
    ),
    ("down", "s3-closed-1m-v6"): (
        27331,
        "d9de7c5d601204a17badbd063c90736516991fbfdeae727acc811aec383450aa",
    ),
    ("tiny", "s3-closed-1m-v1"): (
        28050,
        "d62831b1342bb77ec3582f52dc5ada7d18a703397366c98dd904172299b19b0b",
    ),
    ("tiny", "s3-closed-1m-v2"): (
        28247,
        "9703bdc0e153a1c2c45d261dabc1571b3c57b1a739f7b22e88865ef295bdc25b",
    ),
    ("tiny", "s3-closed-1m-v3"): (
        28608,
        "8fd870630a63009b27b99d270ebf724c9612208a0483959fa6353647a021198c",
    ),
    ("tiny", "s3-closed-1m-v4"): (
        28877,
        "9b900018e285b450f36c139634c6b40683b0ded392296fbcbc1c781744c396fc",
    ),
    ("tiny", "s3-closed-1m-v5"): (
        29585,
        "b7ab9f2b5ec493ac34171d991fa87fc30fd6a8f0d62134f53c8c4749d9a44b62",
    ),
    ("tiny", "s3-closed-1m-v6"): (
        31607,
        "2a9a0f4cee4d572b394bdd8dab1cf36ab63abb3233553166583d545cbbc613f1",
    ),
    ("text_types", "s3-closed-1m-v1"): (
        22083,
        "33ce961cbe79e7a5a6940bd140707581d0915447cc5c10f734698438eb41bc3a",
    ),
    ("text_types", "s3-closed-1m-v2"): (
        22027,
        "1ba64e852d8e79039c95149f3c6fefb49b7c094f8a0442758b6ec3558efc6261",
    ),
    ("text_types", "s3-closed-1m-v3"): (
        22388,
        "29917b2b295c4bf9e09a0e5436e7bc0f1f99792a971a120be169f07968ee6b88",
    ),
    ("text_types", "s3-closed-1m-v4"): (
        22582,
        "079d1147d18828e425cad9733fce2ed926798526bc767752397120c3cf11e487",
    ),
    ("text_types", "s3-closed-1m-v5"): (
        23124,
        "482905cb46cf29382f8b94752b0e2595302ce7bd7314fbf5b7be5724e7563072",
    ),
    ("text_types", "s3-closed-1m-v6"): (
        24868,
        "32d4e08812461ca1b3202d0e6a55a2d37e64ed655cb5ce06f4fd8d41b102a5c6",
    ),
    ("partial_unicode", "s3-closed-1m-v1"): (
        47826,
        "3d41ac25bf5ee038392c658b16ca4ad0547962920938f7ddafe8abce9b11e5da",
    ),
    ("partial_unicode", "s3-closed-1m-v2"): (
        48170,
        "e3a8d58ec258f17d6d4acb62b61db0b96e25fea2677998b1ba36935c8f3d44a2",
    ),
    ("partial_unicode", "s3-closed-1m-v3"): (
        48892,
        "391956fc48d701e1b5e16f49709666026710adc3135f6a55ac28d0839c2d1503",
    ),
    ("partial_unicode", "s3-closed-1m-v4"): (
        49430,
        "4028d4968c6efb1ec1647b7ad62cb1375ce52e82029bb38fd861553c99c27b8f",
    ),
    ("partial_unicode", "s3-closed-1m-v5"): (
        50874,
        "b4d2f382d76c36b9bdeec84e853e99468d9a37039b47ca519ce4ea0c7d1dbd37",
    ),
    ("partial_unicode", "s3-closed-1m-v6"): (
        54837,
        "e295a39db7e43ab9bb6ec868db8ae5cb7bff6a63c7fb4ba15997c4a5262f8d81",
    ),
}


@pytest.mark.parametrize("name", SCENES)
@pytest.mark.parametrize("version", VERSIONS)
def test_complete_frame_preserves_pre_refactor_bytes_and_digest(name, version):
    source = scene(name)
    before = deepcopy(source)
    encoded = canonical(
        module.build_frame(source, environment="SANDBOX", feature_version=version)
    ).encode()
    assert source == before
    expected_size, expected_digest = GOLDEN[name, version]
    assert len(encoded) == expected_size
    assert digest(encoded.decode()) == expected_digest


def test_internal_fixed_serializer_matches_original_canonical_bytes(monkeypatch):
    original = module.json.dumps
    checked = []

    def dumps(value, **kwargs):
        encoded = original(value, **kwargs)
        assert kwargs == {
            "sort_keys": True,
            "separators": (",", ":"),
            "allow_nan": False,
        }
        assert encoded.encode() == canonical(value).encode()
        checked.append(True)
        return encoded

    # Only replace this module's reference: generic canonical must keep the
    # real json module, so the comparison does not recurse through the spy.
    monkeypatch.setattr(module, "json", SimpleNamespace(dumps=dumps))
    module.build_frame(scene("partial_unicode"), environment="SANDBOX")
    assert len(checked) == 2


def count_amount_calls(monkeypatch):
    original = module.amount
    calls = []

    def amount(value, *, positive):
        calls.append((type(value), value, positive))
        return original(value, positive=positive)

    monkeypatch.setattr(module, "amount", amount)
    return calls


def test_amount_cache_is_local_to_one_symbol_and_one_call(monkeypatch):
    calls = count_amount_calls(monkeypatch)
    source = scene("flat_zero")
    first = module.build_frame(source, environment="SANDBOX")
    assert calls == [(str, "100", True), (str, "0", False)]
    assert module.build_frame(source, environment="SANDBOX") == first
    assert calls == [(str, "100", True), (str, "0", False)] * 2
    calls.clear()
    source["candles"]["ETHUSDT"] = deepcopy(source["candles"]["BTCUSDT"])
    module.build_frame(source, environment="SANDBOX")
    assert calls == [(str, "100", True), (str, "0", False)] * 2


def test_equal_decimal_values_keep_text_type_and_positive_cache_identity(monkeypatch):
    calls = count_amount_calls(monkeypatch)
    source = scene("text_types")
    output = module.build_frame(source, environment="SANDBOX")
    for value in (100, "100", "100.00", "1E+2"):
        assert calls.count((type(value), value, True)) == 1
    raw = output["raw_windows"]["BTCUSDT"]["15m"]
    assert [row["c"] for row in raw[:4]] == ["100", "100", "100.00", "1E+2"]
    assert (str, "0", False) in calls
    # The same zero already accepted as volume must not become a valid price.
    source["candles"]["BTCUSDT"][1]["c"] = "0"
    with pytest.raises(ValueError, match="candle number outside bounds"):
        module.build_frame(source, environment="SANDBOX")
    assert calls[-1] == (str, "0", True)


class StrSubclass(str):
    pass


class IntSubclass(int):
    pass


@pytest.mark.parametrize("version", VERSIONS)
@pytest.mark.parametrize(
    "field,value,message",
    [
        ("c", True, "bounded decimal strings or integers required"),
        ("c", 100.0, "bounded decimal strings or integers required"),
        ("c", Decimal(100), "bounded decimal strings or integers required"),
        ("c", StrSubclass("100"), "bounded decimal strings or integers required"),
        ("c", IntSubclass(100), "bounded decimal strings or integers required"),
        ("c", [], "bounded decimal strings or integers required"),
        (
            "c",
            {"secret": "not-a-number"},
            "bounded decimal strings or integers required",
        ),
        ("c", "1" * 81, "bounded decimal strings or integers required"),
        ("c", 10**81, "bounded decimal strings or integers required"),
        ("c", "invalid", "invalid candle number"),
        ("c", "NaN", "candle number outside bounds"),
        ("c", "Infinity", "candle number outside bounds"),
        ("c", "1e21", "candle number outside bounds"),
        ("c", "1e-999", "candle number outside indicator range"),
        ("c", "0", "candle number outside bounds"),
        ("v", False, "bounded decimal strings or integers required"),
        ("v", "-1", "candle number outside bounds"),
    ],
)
def test_warm_cache_keeps_original_invalid_number_rejection(
    version, field, value, message
):
    source = scene("text_types")
    # The preceding bar warms successful int/str keys before malformed input.
    source["candles"]["BTCUSDT"][1][field] = value
    with pytest.raises(ValueError, match=message):
        module.build_frame(source, environment="SANDBOX", feature_version=version)


@pytest.mark.parametrize(
    "defect", ["time", "shape", "taker_volume", "ohlc", "credential_key"]
)
def test_cached_numbers_never_bypass_each_bar_validation(defect):
    source = scene("flat_zero")
    bar = source["candles"]["BTCUSDT"][100]
    if defect == "time":
        bar["t"] += 60000
    elif defect == "shape":
        del bar["o"]
    elif defect == "taker_volume":
        bar["tbv"] = "100"
    elif defect == "ohlc":
        bar["h"] = "99"
    else:
        bar["api_key"] = "must-not-enter-evidence"
    with pytest.raises(ValueError):
        module.build_frame(source, environment="SANDBOX")


def test_generic_canonical_keeps_credential_and_float_rejection():
    with pytest.raises(ValueError, match="credential"):
        canonical({"bars": [{"api_key": "not-a-real-credential"}]})
    with pytest.raises(ValueError, match="decimal strings"):
        canonical({"bars": [{"price": 100.0}]})
