import tempfile
import unittest
from pathlib import Path

from demo_mdcx_cli import (
    HostRateLimiter,
    Movie,
    ThrottledSession,
    collect_number_args,
    extract_jav321_outline,
    merge_movie_fields,
    write_nfo,
)
import requests


class MetadataMergeTests(unittest.TestCase):
    def test_merge_movie_fields_fills_outline_from_later_source(self) -> None:
        primary = Movie(
            number="BBI-138",
            title="超エリート外科医の痴態 桜木凛",
            actors=["桜木凛"],
            detail_url="https://www.javbus.com/BBI-138",
            poster_url="https://example.test/poster.jpg",
            source="javbus",
        )
        supplemental = Movie(
            number="BBI-138",
            outline="概要テキスト",
            originalplot="原文の概要",
            poster_url="https://example.test/small.jpg",
            source="dmm",
        )

        merged = merge_movie_fields([primary, supplemental])

        self.assertEqual(merged.title, primary.title)
        self.assertEqual(merged.actors, primary.actors)
        self.assertEqual(merged.poster_url, primary.poster_url)
        self.assertEqual(merged.outline, supplemental.outline)
        self.assertEqual(merged.originalplot, supplemental.originalplot)
        self.assertEqual(merged.outline_source, "dmm")


class Jav321ParserTests(unittest.TestCase):
    def test_extract_jav321_outline_uses_story_block_not_recommendations(self) -> None:
        document = """
        <iframe src="https://avgle.com/embed/demo"></iframe>
        <div class="row"><div class="col-md-12">「外科医はねぇ…Sじゃなきゃいけないの！私にとっては天職！！」待望の第二弾は病院中の肉棒を淫穴にブチ込み反応を愉しみながら犯しまくる淫乱女…超エリート外科医！</div></div>
        <div class="panel panel-info"><div class="panel-body"><div class="thumbnail"><a href="/video/bbi00137">極上痴女の誘惑逆ナンパ-FUCK ON THE BEACH- 蓮実クレア</a></div></div></div>
        """

        outline = extract_jav321_outline(document)

        self.assertIn("外科医はねぇ", outline)
        self.assertNotIn("極上痴女", outline)


class NfoTests(unittest.TestCase):
    def test_write_nfo_writes_plot_outline_and_originalplot(self) -> None:
        movie = Movie(
            number="BBI-138",
            title="超エリート外科医の痴態 桜木凛",
            actors=["桜木凛"],
            outline="日本語の作品紹介",
            originalplot="日本語の作品紹介",
            poster_url="https://example.test/poster.jpg",
        )

        with tempfile.TemporaryDirectory() as tmpdir:
            target = Path(tmpdir) / "BBI-138.nfo"
            write_nfo(movie, "poster.jpg", target)
            document = target.read_text(encoding="utf-8")

        self.assertIn("<plot>日本語の作品紹介</plot>", document)
        self.assertIn("<outline>日本語の作品紹介</outline>", document)
        self.assertIn("<originalplot>日本語の作品紹介</originalplot>", document)
        self.assertIn("<name>桜木凛</name>", document)


class FakeClock:
    def __init__(self) -> None:
        self.now = 0.0
        self.sleeps: list[float] = []

    def monotonic(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds


class RateLimitTests(unittest.TestCase):
    def test_host_rate_limiter_waits_between_same_host_requests(self) -> None:
        clock = FakeClock()
        limiter = HostRateLimiter(requests_per_second=2, clock=clock.monotonic, sleeper=clock.sleep)

        first = limiter.wait("https://example.test/a")
        second = limiter.wait("https://example.test/b")
        third = limiter.wait("https://other.test/c")

        self.assertEqual(first, 0)
        self.assertEqual(second, 0.5)
        self.assertEqual(third, 0)
        self.assertEqual(clock.sleeps, [0.5])


class FakeRetrySession(ThrottledSession):
    def __init__(self, statuses: list[int], **kwargs) -> None:
        super().__init__(**kwargs)
        self.statuses = statuses
        self.calls = 0

    def _raw_request(self, method: str, url: str, **kwargs) -> requests.Response:
        self.calls += 1
        response = requests.Response()
        response.status_code = self.statuses.pop(0)
        response.url = url
        return response


class RetryTests(unittest.TestCase):
    def test_throttled_session_retries_429_with_backoff(self) -> None:
        sleeps: list[float] = []
        session = FakeRetrySession([429, 200], request_retries=2, retry_base_delay=0.25, sleeper=sleeps.append)

        response = session.get("https://example.test/search")

        self.assertEqual(response.status_code, 200)
        self.assertEqual(session.calls, 2)
        self.assertEqual(sleeps, [0.25])


class BatchInputTests(unittest.TestCase):
    def test_collect_number_args_combines_cli_and_file_numbers(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            number_file = Path(tmpdir) / "numbers.txt"
            number_file.write_text("\n# comment\nssni-589\n\nIPTD-398\n", encoding="utf-8")

            numbers = collect_number_args(["bbi-138"], number_file)

        self.assertEqual(numbers, ["bbi-138", "ssni-589", "IPTD-398"])


if __name__ == "__main__":
    unittest.main()
