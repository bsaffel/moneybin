"""Tests for gold key hashing."""

from moneybin.matching.hashing import gold_key_unmatched


class TestGoldKeyUnmatched:
    """Tests for gold_key_unmatched."""

    def test_deterministic(self) -> None:
        key1 = gold_key_unmatched("csv", "export", "acct1", "abc123")
        key2 = gold_key_unmatched("csv", "export", "acct1", "abc123")
        assert key1 == key2

    def test_length_is_16_hex(self) -> None:
        key = gold_key_unmatched("ofx", "institution", "checking", "FITID001")
        assert len(key) == 16
        assert all(c in "0123456789abcdef" for c in key)

    def test_different_inputs_produce_different_keys(self) -> None:
        key1 = gold_key_unmatched("csv", "export", "acct1", "abc")
        key2 = gold_key_unmatched("ofx", "institution", "acct1", "abc")
        assert key1 != key2

    def test_pipe_delimited_input(self) -> None:
        import hashlib

        expected = hashlib.sha256(b"csv|export|acct1|txn123").hexdigest()[:16]
        assert gold_key_unmatched("csv", "export", "acct1", "txn123") == expected
