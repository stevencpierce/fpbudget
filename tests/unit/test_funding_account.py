"""actuals.funding_account — the ONE rule for "which card / account paid
this" (2026-12-03). Pure: no Flask, no DB (the mirror is passed in as
`index`).

  • a QuickBooks card charge → "Chase Ink ••4417" (nickname wins)
  • a bank ACH / a check → "Ops Checking ••1101 · ACH" / "· Check #1041"
  • an Accounts Payable ref → "Accounts Payable"
  • a receipt / manual row → payment method + last four
  • the legacy "CC: 1234" the old sync wrote into account_code_name still
    reads until the backfill clears it; the raw AccountRef name is read
    when the mirror lacks the account
  • funding_options groups rows by account with counts; is_card_payment
    says a bank payment that carries the bank's last four is not a card

Run: python -m pytest tests/unit/test_funding_account.py -q --confcutdir=tests/unit -o addopts=""
"""
import os
import sys

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..")))

from actuals import (funding_account, funding_options, last4_from_name, is_card_payment,  # noqa: E402
                     ADMIN_POOL_CSV_COLUMNS, admin_pool_csv)


MIRROR = {
    "41": {"id": "41", "name": "Chase Ink", "mask": "4417", "type": "Credit Card", "nickname": None},
    "42": {"id": "42", "name": "Ops Checking", "mask": "1101", "type": "Bank", "nickname": None},
    "43": {"id": "43", "name": "Amex Business Platinum", "mask": "9023", "type": "Credit Card",
           "nickname": "Steven's Amex"},
    "44": {"id": "44", "name": "Accounts Payable (A/P)", "mask": "", "type": "Accounts Payable", "nickname": None},
}


class Row(dict):
    """Attribute access like a Transaction, dict access like a payload."""
    def __getattr__(self, k):
        return self.get(k)


def _qbo(**kw):
    base = {"qbo_txn_id": "1", "qbo_txn_type": "Purchase", "qbo_account_id": "41",
            "card_last4": None, "payment_method": None, "payment_type": "CreditCard",
            "check_number": None, "qbo_account_name": None, "account_code": None,
            "account_code_name": None}
    base.update(kw)
    return Row(base)


def test_last4_from_name():
    assert last4_from_name("Chase Ink 8432") == "8432"
    assert last4_from_name("Amex ••1005") == "1005"
    assert last4_from_name("Checking - 1101") == "1101"
    assert last4_from_name("Chase Ink") is None
    assert last4_from_name(None) is None


def test_card_from_mirror():
    f = funding_account(_qbo(), index=MIRROR)
    assert f["kind"] == "card" and f["name"] == "Chase Ink" and f["last4"] == "4417"
    assert f["label"] == "Chase Ink ••4417" and f["short"] == "Ink ••4417"
    assert f["account"] == "Chase Ink ••4417" and f["key"] == "acct:41" and f["suffix"] is None


def test_nickname_names_the_account_and_long_names_shorten():
    f = funding_account(_qbo(qbo_account_id="43"), index=MIRROR)
    assert f["name"] == "Steven's Amex" and f["label"] == "Steven's Amex ••9023"
    assert f["short"] == "Amex ••9023", "a long name shows its last word in the column"
    g = funding_account(_qbo(qbo_account_id="43"), index={"43": {**MIRROR["43"], "nickname": None}})
    assert g["label"] == "Amex Business Platinum ••9023" and g["short"] == "Platinum ••9023"


def test_bank_ach_and_check():
    ach = funding_account(_qbo(qbo_account_id="42", qbo_txn_type="BillPayment", payment_type="Check"),
                          index=MIRROR)
    assert ach["kind"] == "bank" and ach["suffix"] == "ACH"
    assert ach["label"] == "Ops Checking ••1101 · ACH" and ach["short"] == "Checking ••1101 · ACH"
    assert ach["account"] == "Ops Checking ••1101", "the filter groups by the account, not the method"
    chk = funding_account(_qbo(qbo_account_id="42", qbo_txn_type="BillPayment", payment_type="Check",
                               check_number="1041"), index=MIRROR)
    assert chk["label"] == "Ops Checking ••1101 · Check #1041"
    purchase_check = funding_account(_qbo(qbo_account_id="42", payment_type="Check"), index=MIRROR)
    assert purchase_check["suffix"] == "ACH", "a bank-feed Purchase with no check number is electronic"
    cash = funding_account(_qbo(qbo_account_id="42", payment_type="Cash"), index=MIRROR)
    assert cash["label"] == "Ops Checking ••1101 · Cash"


def test_accounts_payable():
    f = funding_account(_qbo(qbo_account_id="44", qbo_txn_type="BillPayment", payment_type=None), index=MIRROR)
    assert f["kind"] == "ap" and f["label"] == "Accounts Payable (A/P)" and f["suffix"] is None


def test_raw_name_when_mirror_lacks_the_account():
    f = funding_account(_qbo(qbo_account_id="99", qbo_account_name="Capital One Spark 7788"), index=MIRROR)
    assert f["kind"] == "card" and f["last4"] == "7788" and f["label"] == "Capital One Spark 7788 ••7788"
    assert f["key"] == "acct:99"
    b = funding_account(_qbo(qbo_account_id="98", qbo_account_name="Savings", payment_type="Check",
                             qbo_txn_type="BillPayment"), index=MIRROR)
    assert b["kind"] == "bank" and b["label"] == "Savings · ACH"
    ap = funding_account(_qbo(qbo_account_id="97", qbo_account_name="Accounts Payable", payment_type=None),
                         index=MIRROR)
    assert ap["kind"] == "ap"


def test_legacy_cc_string_in_account_code_name_still_reads():
    f = funding_account(_qbo(qbo_account_id=None, account_code_name="CC: 4417", payment_type=None), index={})
    assert f["kind"] == "card" and f["last4"] == "4417" and f["label"] == "••4417" and f["key"] == "card:4417"
    b = funding_account(_qbo(qbo_account_id=None, account_code_name="Acct: 1101", payment_type=None,
                             qbo_txn_type="BillPayment"), index={})
    assert b["kind"] == "bank" and b["label"] == "Bank ••1101 · ACH"
    # a CODED row's account_code_name is the COA name — never an account
    coded = funding_account(_qbo(qbo_account_id=None, account_code=2601, account_code_name="CC: 4417",
                                 payment_type=None), index={})
    assert coded["kind"] is None and coded["label"] == ""


def test_bare_last_four_and_bill_payment_fallbacks():
    f = funding_account(_qbo(qbo_account_id=None, card_last4="4417", payment_type=None), index={})
    assert f["kind"] == "card" and f["label"] == "••4417"
    b = funding_account(_qbo(qbo_account_id=None, qbo_txn_type="BillPayment", payment_type=None), index={})
    assert b["kind"] == "bank" and b["label"] == "Bank · ACH" and b["key"] is None
    nothing = funding_account(_qbo(qbo_account_id=None, payment_type=None, qbo_txn_type="Purchase"), index={})
    assert nothing["kind"] is None and nothing["label"] == "" and nothing["short"] == ""


def test_receipt_and_manual_rows():
    r = funding_account(Row(payment_method="company_card", card_last4="4417"), index=MIRROR)
    assert r["kind"] == "card" and r["label"] == "Company card ••4417" and r["key"] == "pm:company_card:4417"
    c = funding_account(Row(payment_method="cash"), index=MIRROR)
    assert c["kind"] == "cash" and c["label"] == "Cash" and c["key"] == "pm:cash"
    k = funding_account(Row(payment_method="check"), index=MIRROR)
    assert k["kind"] == "bank" and k["label"] == "Check" and k["suffix"] is None
    receipt = funding_account(Row(source="doc_upload", card_last4="9023"), index=MIRROR)
    assert receipt["kind"] == "card" and receipt["label"] == "••9023" and receipt["key"] == "card:9023"
    assert funding_account(Row(source="manual_entry"), index=MIRROR)["label"] == ""


def test_funding_options_group_by_account_with_counts():
    rows = [_qbo(), _qbo(qbo_txn_id="2"), _qbo(qbo_txn_id="3", qbo_account_id="42", qbo_txn_type="BillPayment",
                                                payment_type="Check", check_number="1041"),
            _qbo(qbo_txn_id="4", qbo_account_id="42", qbo_txn_type="BillPayment", payment_type="Check"),
            Row(payment_method="cash"), Row(source="manual_entry")]
    opts = funding_options(rows, index=MIRROR)
    assert [(o["key"], o["label"], o["count"]) for o in opts] == [
        ("acct:41", "Chase Ink ••4417", 2),
        ("acct:42", "Ops Checking ••1101", 2),     # ACH and the check are one account
        ("pm:cash", "Cash", 1),
    ]
    # a payload row that already carries `funding` is grouped from it
    assert funding_options([{"funding": {"key": "acct:41", "account": "Chase Ink ••4417", "kind": "card"}}])[0]["count"] == 1


def test_is_card_payment_uses_the_funding_kind():
    card = _qbo(card_last4="4417")
    bank = _qbo(qbo_account_id="42", qbo_txn_type="BillPayment", payment_type="Check", card_last4="1101")
    # Outside an app context the mirror is empty: the rule falls back to the
    # payload facts — a Check-type payment with a last four is a bank, not a card.
    assert is_card_payment(bank) is False
    assert is_card_payment(card) is True
    assert is_card_payment(Row(payment_method="personal_card")) is True
    assert is_card_payment(Row(payment_method="ach", card_last4="1101")) is False


def test_csv_has_the_account_kind_column():
    assert ADMIN_POOL_CSV_COLUMNS[-2:] == ("account_kind", "id")
    text = admin_pool_csv([{"id": 7, "date": "2026-10-22", "vendor": "Lensrentals", "amount": 912.0,
                            "card_last4": "4417", "account": "Chase Ink ••4417", "source": "qbo_sync",
                            "project": None, "project_id": None, "line": None, "backup": "none",
                            "excluded": False, "claim_conflict": False, "qbo_txn_id": "18822",
                            "qbo_txn_type": "Purchase", "payment_method": None,
                            "funding": {"kind": "card", "label": "Chase Ink ••4417"}}])
    row = text.splitlines()[1].split(",")
    assert row[4] == "Chase Ink ••4417" and row[-2] == "card" and row[-1] == "7"
