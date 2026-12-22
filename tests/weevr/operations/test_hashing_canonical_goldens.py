"""Frozen canonical hash key output, the same under every session time zone.

Under ``hash_encoding: canonical`` a key's hash input depends only on the values: a
timestamp is rendered as microseconds since the epoch, a decimal without trailing
fractional zeros, binary as hex. The fixture builds its timestamps from epoch
microseconds, so the rows are the same instants whatever the session time zone, and the
hashes must not move between UTC and America/New_York, or with ANSI mode on or off (which
changes how Spark casts a decimal to text).

The goldens were captured on Spark 4.1.1 when the canonical encoding shipped. They are
frozen: never regenerate them to make this test pass. A mismatch is a data break for
every table keyed under the canonical encoding.
"""

from __future__ import annotations

from collections.abc import Iterator

import pytest
from pyspark.sql import SparkSession

from weevr.model.keys import ChangeDetectionConfig, KeyConfig
from weevr.operations.hashing import compute_keys

ALGORITHMS = ["xxhash64", "sha1", "sha256", "sha384", "sha512", "md5", "crc32", "murmur3"]
VALUE_COLUMNS = ["i", "l", "d", "dec", "dt", "ts", "ntz", "b", "s", "bin"]
TIME_ZONES = ["UTC", "America/New_York"]
ANSI_MODES = ["true", "false"]

FIXTURE_SQL = """SELECT id, i, l, d, dec, dt, timestamp_micros(us) AS ts, ntz, b, s, bin FROM VALUES
  (1, 1, 9223372036854775807, CAST('-0.0' AS DOUBLE), CAST('12345.6789' AS DECIMAL(38,10)),
   DATE'2024-02-29', 1709251199123456L, TIMESTAMP_NTZ'2024-02-29 23:59:59.123456', true,
   'héllo|world', X'00FF'),
  (2, -1, -9223372036854775808, CAST('NaN' AS DOUBLE), CAST('-0.0000000001' AS DECIMAL(38,10)),
   DATE'1970-01-01', 0L, TIMESTAMP_NTZ'1970-01-01 00:00:00', false, '', X''),
  (3, 2147483647, 0, 1.0E300D, CAST('0' AS DECIMAL(38,10)),
   DATE'9999-12-31', 946728000100000L, TIMESTAMP_NTZ'2000-01-01 12:00:00.1', true, ' padded ',
   X'DEADBEEF'),
  (4, -2147483648, 42, 1.0E-300D, CAST('99999999999999999999999999.9999999999' AS DECIMAL(38,10)),
   DATE'2000-01-01', 2147483648000000L, TIMESTAMP_NTZ'2038-01-19 03:14:08', false, '__NULL__',
   X'00'),
  (5, 0, 1, 1.0E7D, CAST('1.5' AS DECIMAL(38,10)),
   DATE'2024-01-01', 1719791999999999L, TIMESTAMP_NTZ'2024-06-30 23:59:59.999999', true, 'a|',
   X'FF'),
  (6, 7, 7, 1234567.0D, CAST('7' AS DECIMAL(38,10)),
   DATE'2024-01-01', 1704067200000001L, TIMESTAMP_NTZ'2024-01-01 00:00:00.000001', true, '1:a',
   X'FE'),
  (7, 8, 8, 0.1D, CAST('0.1' AS DECIMAL(38,10)),
   DATE'2024-01-01', 1704067200000000L, TIMESTAMP_NTZ'2024-01-01 00:00:00', true, '~', X'02'),
  (8, NULL, NULL, CAST(NULL AS DOUBLE), CAST(NULL AS DECIMAL(38,10)),
   CAST(NULL AS DATE), CAST(NULL AS BIGINT), CAST(NULL AS TIMESTAMP_NTZ), CAST(NULL AS BOOLEAN),
   CAST(NULL AS STRING), CAST(NULL AS BINARY))
  AS t(id, i, l, d, dec, dt, us, ntz, b, s, bin)
"""


@pytest.fixture()
def session_time_zone(spark: SparkSession) -> Iterator[None]:
    """Restore the session time zone and ANSI mode after a test changes them."""
    keys = ("spark.sql.session.timeZone", "spark.sql.ansi.enabled")
    before = {key: spark.conf.get(key) for key in keys}
    yield
    for key, value in before.items():
        if value is not None:
            spark.conf.set(key, value)


def _hash(spark: SparkSession, columns: list[str], algorithm: str, encoding: str) -> list[object]:
    keys = KeyConfig(
        hash_encoding=encoding,  # type: ignore[arg-type]
        change_detection=ChangeDetectionConfig(name="h", columns=columns, algorithm=algorithm),  # type: ignore[arg-type]
    )
    rows = compute_keys(spark.sql(FIXTURE_SQL), keys).orderBy("id").select("h").collect()
    return [r["h"] for r in rows]


def compute_hashes(spark: SparkSession) -> dict[str, list[object]]:
    """Every algorithm over all columns, plus sha256 of each column alone, by row id."""
    out = {a: _hash(spark, VALUE_COLUMNS, a, "canonical") for a in ALGORITHMS}
    for column in VALUE_COLUMNS:
        out[f"sha256/{column}"] = _hash(spark, [column], "sha256", "canonical")
    return out


GOLDENS: dict[str, list[object]] = {
    "xxhash64": [
        6163168045771631911,
        -3254529832053082884,
        7129905959585629564,
        -2377786360731389933,
        4960277758027251926,
        2828886803051116312,
        5319597025580289047,
        6958913858573492417,
    ],
    "sha1": [
        "230e492e696d64aa3222d6ee2ae7a0757922636e",
        "1ad8ac35505029c61b4dac06681b4e174904eab7",
        "1ddd86be2280b86b76dbe3577abddc458eeb72f6",
        "c7dd1e7f1705b2f7817b26f5cbcb3f03cb8cf9a9",
        "2ccfa6af534c3d1b52720d4d75a410777d258182",
        "f8cf66b2432cb5e606ecaf226e59669e4024bbb0",
        "202a16217b53b27e33e8433d53dbb33144a383ed",
        "33ac9e95596e91e1fd74727ca17b01c4eff475b7",
    ],
    "sha256": [
        "55480f54afb3e761a08526451e38c319a4d459a09145e31e5c797a2fd7d730ef",
        "9ce4177ce2985c14131cd050d734f1a141ac37b2e86e51338e53f809894804a8",
        "982764a756b970b53c4a5c45023cf334c378a1556d9f9dfdbb9c115f9b28f8f7",
        "a2ec28e7cd7b37ae84492d77e51a75be6af0724709b496ecddaa314172a7b07e",
        "0f8ae6644c80d9886d6f6f2df808949a64d0f70ed7195699186581845991e88f",
        "8279b793881de275bb6fb6ac2855624396bca243d517db025ac3ce609e871df8",
        "a1fda2543966e1af35e9e43e559cc237dbfa109accd6572d71e8da171294ca94",
        "1d8bc6a148a66ffe9c0c2352a1d41ea2bbef21c5339b79a2d24d24ec35b01cc9",
    ],
    "sha384": [
        "ce7467d0eb41e951b5f2e3f1623b345e9f742f6919ebcafbb5c017f249ef3139a48fe41c7dd16296383bae15d7033444",
        "cc4eca7d6b7fb160c7e484e823ca609ad242d3bdfdf3973f658f79cf2ceadfcff4488cbc8a02bcf937d86f49927563f4",
        "dae2113e74cd2584a90f13e7a474f41c1e859791771ffd8af11c65b53671ecadae8ed8d431c0070a0d1a1cf29e84a9e7",
        "379462858c0a7cf430d4128ed0184222d9b290eecf60ada01eed500844d2aa3d545e71936adc2f4583cf4a0d3d9a7bdc",
        "b772c99b785ae33f5d4c6af619add0e88849079663f7b4ba676f8be4c8c0b22393bb72fa4c16f5dade2be2c3036bb164",
        "a6630b4a585cb0171b1731b698b8e62f379a829071cebdbac2c40117c8f6b51bf8dcb8528624f21b56a76020ecbcac72",
        "537d0a5d194b2dea07b955ad7af89083f358431d0b91323924a3563ef1d468409a7d43d450e138338456f3ede8ef2a43",
        "289f2dcb747e3918aa7180624a3f20f188093d89cd5a0beb1e20442b3515299eaf1752acc1d21a9c28c0be115a911cb5",
    ],
    "sha512": [
        "253dffcd0f65aa5c045998d7abfc2d96c89b1cfc88dd51d070c03c8173ca8d13fa93aba8020b15fd1d7bc39f0b542a65907a399fcf31d343a87fcd10b80b9f36",
        "248e454c6f135083cac23cbf7c87effce776f730b7e5512d0e041077f81092b320be4352bf16b40760e483b877271f83e6bff9de1aeb6c169d1981686e6e88fd",
        "8fdc62634cfc5bab471a876fe7b9d4f641b691df43956db30c5149f32cd6ac5e65aba883538b3ab5743abb024b681c5e8ad24c3edfc5f50b5f1e9742c435a2d6",
        "ab83e18550b20fb54a095a248cadcf2f0ccb18ea8237e25f5b85acc9eb41d1d34b2032fa707654a8de2e06ac14d771ec70d0767bbdc4aedd8d407cbd7ec77cbf",
        "7b31cfa0528b98cf4b85d42afdb5c080d628830882225a83f047d5c33ff61f6523f0271deb4791e95006b6662839d2e3cbc8be46b50c1935fd98cc0eb87b3558",
        "4b7771d081a4d9413c7318fa24bc0315c06cc17b9b84a7886da6d612b0292171d6f4ad68dc0b70ce20e205a351abe3725db9bf7150f377785341a1e05d9eb424",
        "bdb77915415e8c6e4fd5c113a83ca77b6b94a95f98280561e89748fbc82b1cc9f3df826b07565da33046b9850661465f9e16e67660b88c416ee268068200647a",
        "db7b9a4efc1ddc55d7136130c6b5f46515bfa3eac03f2c0ed0b16d633c51d1f894153cffd6e5f390e19f8293194acaef00a81edb65cba1cb6639ffb5fecd25b9",
    ],
    "md5": [
        "3a4a548e84293851b7e2f7774fe30017",
        "e1e9a2945ef57e55a310011b6789b156",
        "6c3a69c4ea57451a93d725348b051270",
        "423524197e21961910b21835cdf207b1",
        "d29993f40ec0650800a7ed3e12abd021",
        "e2dd2cf8976401efe29e7841befcc771",
        "325f59da992d7d0ff245e84ab7766cba",
        "7a069d104047d3895d6127443a952cac",
    ],
    "crc32": [
        2111826353,
        3992300998,
        2349195710,
        2943260299,
        3956170276,
        38266958,
        1241719776,
        2460108135,
    ],
    "murmur3": [
        -50159814,
        -1809778982,
        -1798571390,
        790658916,
        117001524,
        1106592546,
        2097972026,
        -1394241797,
    ],
    "sha256/i": [
        "d6b5915c46057bcb005f46f6433df65609dd3a7a57af75ac1a5a4a7c299ebffb",
        "6d4bffaac5348f1acca505ec7e40b039a761ac2bb97b7a88c343ff3eccb118b9",
        "ef6b68e1a954047d604132f4f6a369ca4b71ef7816679d583d6fe2fe909d214c",
        "fef716dd2f420da32b3330c3523a03724f220afd2d64330e24f62fc86d467eb9",
        "a6685f3b62d57bfc4935263140bae87fcd48088975c238c1c8455fa2c716659d",
        "3d5f0fd838606f1f7c5b2a7cf3cfaa325e5552bc8f28ff26559445531a30fa60",
        "546201ca810396beb8d28b1a531c42eaed7b7b3c90985d9bec5833d05c13d0ae",
        "7ace431cb61584cb9b8dc7ec08cf38ac0a2d649660be86d349fb43108b542fa4",
    ],
    "sha256/l": [
        "cbe68bff7c8e1a581653d920097fda90b0b487df76abf7ec5c8f8cf7c3e0f738",
        "251fd66ab66103562d1bc23554d9e68bafd3859b786800f440c4794ea089866e",
        "a6685f3b62d57bfc4935263140bae87fcd48088975c238c1c8455fa2c716659d",
        "c93050b1b9ffe92153f7f1f648d35080f5895aaa5fb17e76278113ae978b405e",
        "d6b5915c46057bcb005f46f6433df65609dd3a7a57af75ac1a5a4a7c299ebffb",
        "3d5f0fd838606f1f7c5b2a7cf3cfaa325e5552bc8f28ff26559445531a30fa60",
        "546201ca810396beb8d28b1a531c42eaed7b7b3c90985d9bec5833d05c13d0ae",
        "7ace431cb61584cb9b8dc7ec08cf38ac0a2d649660be86d349fb43108b542fa4",
    ],
    "sha256/d": [
        "9b17309c53d8978048989d2cca8cd365810bcc2788fd31df85f82bbf550bac62",
        "5680a0d630550391b33e6b21ee4564e4d9fa3c1ad0195fb77f72a65481768bff",
        "c219cbbfc3ddc1111490d16001a8daf0d0bb62341a452e065c0203373f004b90",
        "5add44159c252cb558eea95b6534f0502d83c28516cb4a7c9a163594774d9576",
        "eb23f61e176bb70033c48e5925f6a50b5332a6d85b5da04f9265cf74582d589f",
        "162dd8115a925696988c88652266f0d31e35ddd2618a3205bf82127ce923b722",
        "ce6878117de026a699289cd3848484e7b043eaf0c389f18d8bac0bd1fdd7da09",
        "7ace431cb61584cb9b8dc7ec08cf38ac0a2d649660be86d349fb43108b542fa4",
    ],
    "sha256/dec": [
        "914400d81908eb86a87a1248d7dc41e37d488651b8a3bef105c07da3a0f2821d",
        "27b784e132fdce441fc9c55c3da4309998b2c2c865e643d9ce7d18e1e0675268",
        "a6685f3b62d57bfc4935263140bae87fcd48088975c238c1c8455fa2c716659d",
        "8609c62cbf1f3a37d448c5e698eb23f064e54a06552f02cf113ac614e52b048a",
        "3669c3d42a26cf7805206c55f7f2269fe2cd4b29d09592d1b638bd75cef015ce",
        "3d5f0fd838606f1f7c5b2a7cf3cfaa325e5552bc8f28ff26559445531a30fa60",
        "ce6878117de026a699289cd3848484e7b043eaf0c389f18d8bac0bd1fdd7da09",
        "7ace431cb61584cb9b8dc7ec08cf38ac0a2d649660be86d349fb43108b542fa4",
    ],
    "sha256/dt": [
        "ce0af51d2f4bfb909b7557cd46d8f404af8706adb94318033ac4b22c660fa2ba",
        "4d6380c08bbb68a9473a1bc2060606ca9bc9cca42c054f5902165407d295efba",
        "0b4d5964ccde5b350348a638fa72a9c03e457d300d9b836cd087a31331021ad7",
        "b09e423eb3fedfc82a3189ab3979034fbf3f03a32b1d7879f7ad5374b668bced",
        "cf9d55cd3b88d09a245c7860e845587a72d11ba03d1561cc2956d7d87f9a3fac",
        "cf9d55cd3b88d09a245c7860e845587a72d11ba03d1561cc2956d7d87f9a3fac",
        "cf9d55cd3b88d09a245c7860e845587a72d11ba03d1561cc2956d7d87f9a3fac",
        "7ace431cb61584cb9b8dc7ec08cf38ac0a2d649660be86d349fb43108b542fa4",
    ],
    "sha256/ts": [
        "eccf74317516f27ff5f26190bf18ad0103dea67a5ac62fd958c64f417efe40db",
        "a6685f3b62d57bfc4935263140bae87fcd48088975c238c1c8455fa2c716659d",
        "f279373e75089c5ef8ab5dd976fd3f6241a9478d74ace7660ddf9fa0516f3296",
        "8d510ee7a9e979b25f2ad6ac4a14bd57975f956864e722f518a7aabd610b009a",
        "f603173b5fab5bc3f0acd036a73f9f948cd45f7598b429b5cf30c06d70418c49",
        "45fa99066ea12ed622ae4a6a0b118384eda3385e8a9efb2faaf725c1327d45df",
        "615db6b4b1195777ecce1eb7a3e4e4a6da7741e64c2bbcbf81cde0639fd603b0",
        "7ace431cb61584cb9b8dc7ec08cf38ac0a2d649660be86d349fb43108b542fa4",
    ],
    "sha256/ntz": [
        "086a91f5361a31be6f7f00314a6df1ba6534bc74c75926013b59478c9d9254c8",
        "fd3eb762b118c19339afb6d62be6f8cf15eb6787d62f4ab5152dd07446a268db",
        "87e3b2fb3c8f220443f65766dd43c2e79726ba88a67b2b9c2ab5617f881532aa",
        "5c14917469a91333ff3115fd3b7e9afd934972d8f67cd6ccf7e0898874b3e696",
        "9f235d821816dda42372311386fdbe73c0a51adcc0635f8c7b0ea23604820f01",
        "3a1dbc8709d721d45ffa5d14ccc9aa36e8ba5cdfb8f267b3b87edd2b4559cfde",
        "71da4c004dfb2edccef5a96a5fe8bf0653942aad55df329a7573a67dd154cf0b",
        "7ace431cb61584cb9b8dc7ec08cf38ac0a2d649660be86d349fb43108b542fa4",
    ],
    "sha256/b": [
        "03efd5e077d6d0767fe3d16e71ee0d5ddd5da60a7819de9bb151c20b0ffcab08",
        "099ea0e6675e5a38711cf6d96e246864f878a3227711f0b529462be6fca2fd92",
        "03efd5e077d6d0767fe3d16e71ee0d5ddd5da60a7819de9bb151c20b0ffcab08",
        "099ea0e6675e5a38711cf6d96e246864f878a3227711f0b529462be6fca2fd92",
        "03efd5e077d6d0767fe3d16e71ee0d5ddd5da60a7819de9bb151c20b0ffcab08",
        "03efd5e077d6d0767fe3d16e71ee0d5ddd5da60a7819de9bb151c20b0ffcab08",
        "03efd5e077d6d0767fe3d16e71ee0d5ddd5da60a7819de9bb151c20b0ffcab08",
        "7ace431cb61584cb9b8dc7ec08cf38ac0a2d649660be86d349fb43108b542fa4",
    ],
    "sha256/s": [
        "058d628c64d7141dbe8c676690f4ea0165a740524b2a0f413a1854b9b0976d28",
        "ba768b331fd86cec803be04e56ab2b3d4c0e98ef4ee4fcd4e72ad7cce61a1d1f",
        "ba4b4c4d1d01855d65db35160af2f4d5403d199b5c116ad8ac07c417d2f3f994",
        "352cc02564e36ccfb6709f4b3653ee59567de95563e66da8b3500c5c6c3a11c4",
        "2c1ccde6586afd3cbbda54a148231ff80981e11ec12402b57a73ff617282e048",
        "4b35c71453118b7b3afa8fd95e3df93ca7ded3f59be928c1bdd84901d73099c3",
        "8fff5ab36d74d83acf409a0a48dbb6edb0b8d161930655e80ea07455e50cc89c",
        "7ace431cb61584cb9b8dc7ec08cf38ac0a2d649660be86d349fb43108b542fa4",
    ],
    "sha256/bin": [
        "2176372223b19cddb2023f199f0d8f0c880cd49be7f69d3cd22df085b212ef90",
        "ba768b331fd86cec803be04e56ab2b3d4c0e98ef4ee4fcd4e72ad7cce61a1d1f",
        "ec79bce054b0c0fb38e6a0726572fcfba1ad566e4cf2ce28062100b620b92f3b",
        "fd7416e1c0ce89f74d7e8c8cfcfc909fde7440a534fc9408ff240ff0d5584b7d",
        "e8c4a2e8d44c197e018e270d0700c9b78a5b1f65023b0a44e6cc7f0b42ad73ef",
        "6a5e9b63a0b7a56379101676a58e7fb7c055a35a9d1f399b6cf4ff4acd00f519",
        "e47cf86551e4d6ceb55375fd2442841029ddfe5cac2eedb37bd8cacd97dc6129",
        "7ace431cb61584cb9b8dc7ec08cf38ac0a2d649660be86d349fb43108b542fa4",
    ],
}


@pytest.mark.spark
@pytest.mark.parametrize("ansi", ANSI_MODES)
@pytest.mark.parametrize("time_zone", TIME_ZONES)
def test_canonical_hashes_match_frozen_goldens(
    spark: SparkSession, session_time_zone: None, time_zone: str, ansi: str
) -> None:
    """Canonical hashes are bit-identical to the goldens under each time zone and ANSI mode."""
    spark.conf.set("spark.sql.session.timeZone", time_zone)
    spark.conf.set("spark.sql.ansi.enabled", ansi)
    assert compute_hashes(spark) == GOLDENS


@pytest.mark.spark
def test_legacy_timestamps_follow_the_session_time_zone(
    spark: SparkSession, session_time_zone: None
) -> None:
    """The control: the same instants hash differently under legacy, so the fixture is live."""
    by_zone = []
    for time_zone in TIME_ZONES:
        spark.conf.set("spark.sql.session.timeZone", time_zone)
        by_zone.append(_hash(spark, ["ts"], "sha256", "legacy"))
    assert by_zone[0] != by_zone[1]


@pytest.mark.spark
def test_decimal_scale_does_not_change_a_canonical_key(spark: SparkSession) -> None:
    df = spark.sql(
        "SELECT 1 AS id, CAST('1.50' AS DECIMAL(10, 2)) AS a, CAST('1.5' AS DECIMAL(38, 10)) AS b,"
        " CAST('100' AS DECIMAL(10, 2)) AS c, CAST('100' AS DECIMAL(5, 0)) AS d,"
        " CAST('1.51' AS DECIMAL(10, 2)) AS e"
    )
    keys = KeyConfig.model_validate(
        {
            "additional_keys": {
                "ka": {"columns": ["a"]},
                "kb": {"columns": ["b"]},
                "kc": {"columns": ["c"]},
                "kd": {"columns": ["d"]},
                "ke": {"columns": ["e"]},
            }
        }
    )
    row = compute_keys(df, keys).first()
    assert row is not None
    assert row["ka"] == row["kb"]
    assert row["kc"] == row["kd"]
    assert row["ke"] != row["ka"]
