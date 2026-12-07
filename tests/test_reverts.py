import json
from pathlib import Path

import pandas as pd
import pytest

from common.reverts import PATTERNS, drop_reverts, is_revert, revert_mask, spark_is_revert

CASES = json.loads((Path(__file__).parent / "fixtures" / "revert_summaries.json").read_text(encoding="utf-8"))


@pytest.mark.parametrize(("lang", "text", "expected"), CASES)
def test_summaries_are_classified_as_expected(lang, text, expected):
    assert is_revert(lang, text) is expected


def test_only_the_four_tracked_languages_have_patterns():
    assert sorted(PATTERNS) == ["de", "en", "es", "fr"]
    assert is_revert("ja", "Reverted edits") is False


def test_pandas_gives_the_same_answers_as_plain_python():
    df = pd.DataFrame(CASES, columns=["lang", "text", "expected"])
    assert revert_mask(df).tolist() == df["expected"].tolist()
    assert len(drop_reverts(df)) == int((~df["expected"]).sum())


def test_spark_gives_the_same_answers_as_plain_python(spark):
    # The detector uses the Spark expression and the sweep uses pandas; if they ever disagree, the
    # sweep stops predicting the detector. Same summaries, same answers, including accents and capitals.
    from pyspark.sql import functions as F

    df = spark.createDataFrame([(i, lang, text) for i, (lang, text, _) in enumerate(CASES)], "i int, lang string, text string")
    got = {r.i: r.r for r in df.select("i", spark_is_revert(F.col("lang"), F.col("text")).alias("r")).collect()}
    wrong = [(CASES[i][0], CASES[i][1]) for i, expected in enumerate(c[2] for c in CASES) if got[i] is not expected]
    assert wrong == []
