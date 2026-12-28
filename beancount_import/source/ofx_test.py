import os

import bs4
import pytest
from beancount.core.amount import Amount
from beancount.core.number import D

from ..journal_editor import JournalEditor
from . import SourceResults, ofx
from .source_test import check_source_example

testdata_dir = os.path.realpath(
    os.path.join(
        os.path.dirname(__file__), '..', '..', 'testdata', 'source', 'ofx'))

examples = [
    ('test_vanguard_basic', 'vanguard.ofx'),
    ('test_vanguard_matching', 'vanguard.ofx'),
    ('test_vanguard_invalid', 'vanguard.ofx'),
    ('test_vanguard_with_cash_account', 'vanguard.ofx'),
    ('test_vanguard_with_cash_account_matching_missing_transfer',
     'vanguard.ofx'),
    ('test_vanguard_with_cash_account_matching_missing_primary',
     'vanguard.ofx'),
    ('test_vanguard401k', 'vanguard401k.ofx'),
    ('test_vanguard_401k_matching', 'vanguard401k.ofx'),
    ('test_vanguard_xfer_in', 'vanguard_xfer_in.ofx'),
    ('test_fidelity_savings', 'fidelity-savings.ofx'),
    ('test_fidelity_treasury', 'fidelity_treasury.ofx'),
    ('test_suncorp', 'suncorp.ofx'),
    ('test_checking', 'checking.ofx'),
    ('test_checking_emptyledgerbal', 'checking-emptyledgerbal.ofx'),
    ('test_td_ameritrade', 'td_ameritrade.ofx'),
    ('test_anzcc', 'anzcc.ofx'),
    ('test_multiple_accounts', 'multiple_accounts.ofx'),
    ('test_bank_medium', 'bank_medium.ofx'),
    ('test_investment_401k', 'investment_401k.ofx'),
    ('test_investment_buy_sell_income', 'investment_buy_sell_income.ofx'),
    ('test_vanguard_roth_ira', 'vanguard_roth_ira.ofx'),
    ('test_vanguard_roth_ira_matching', 'vanguard_roth_ira.ofx'),
    ('test_checking2', 'checking2.ofx'),
    ('test_checking2_matching', 'checking2.ofx'),
    ('test_amex', 'amex.ofx'),
    ('test_fidelity', 'fidelity.ofx'),
    ('test_fidelity_ira', 'fidelity-ira.ofx'),
    ('test_non_default_capital_gains', 'vanguard401k.ofx'),
]


@pytest.mark.parametrize('name,ofx_filename', examples)
def test_source(name: str, ofx_filename: str):
    check_source_example(
        example_dir=os.path.join(testdata_dir, name),
        source_spec={
            'module': 'beancount_import.source.ofx',
            'ofx_filenames': [os.path.join(testdata_dir, ofx_filename)],
        },
        replacements=[(testdata_dir, '<testdata>')])

def test_find_ofx_id_for_account():
    ofx_ids = {
        'Assets:Vanguard:401k': 1,
    }
    for (account, want) in [
        ('Assets:Vanguard:401k:PreTax:VGI1', 1),
        ('Assets:Vanguard:401k:PreTax', 1),
        ('Assets:Vanguard:401k:VG1', 1),
        ('Assets:Vanguard:401k', 1),
        ('Assets:Vanguard:Unknown', None),
        ('Assets:Vanguard:401k:PreTax:Excessive:VGI1', None),
    ]:
        assert ofx.find_ofx_id_for_account(account, ofx_ids) == want, account


_OFX_HEADER = (b'OFXHEADER:100\r\nDATA:OFXSGML\r\nVERSION:102\r\n'
               b'SECURITY:NONE\r\nENCODING:USASCII\r\nCHARSET:1252\r\n'
               b'COMPRESSION:NONE\r\nOLDFILEUID:NONE\r\nNEWFILEUID:NONE\r\n\r\n')


def test_decode_ofx_zero_balances_are_not_utf7():
    # Several signed zero amounts made BeautifulSoup's encoding detection
    # pick UTF-7, garbling every value.
    contents = _OFX_HEADER + (
        b'<OFX><INVPOS><MKTVAL>+00000000000.00<DTPRICEASOF>20200131</INVPOS>'
        b'<INVBAL><AVAILCASH>+00000000000.00<MARGINBALANCE>+00000000000.00'
        b'<SHORTBALANCE>+00000000000.00<BUYPOWER>+00000000000.00<BALLIST>'
        b'</INVBAL></OFX>')
    soup = bs4.BeautifulSoup(ofx.decode_ofx(contents), 'html.parser')
    assert ofx.find_child(soup, 'mktval') == '+00000000000.00'
    assert ofx.find_child(soup, 'buypower') == '+00000000000.00'


def test_decode_ofx_windows_1252():
    assert ofx.decode_ofx(b'<NAME>Caf\xe9 Rouge') == '<NAME>Caf\xe9 Rouge'
    assert ofx.decode_ofx('<NAME>Caf\xe9'.encode('utf-8')) == '<NAME>Caf\xe9'


@pytest.mark.parametrize('second_amount', ['-100.0', '-3.25'])
def test_same_fitid_bank_transactions(tmp_path, second_amount):
    statement = tmp_path / 'card.ofx'
    statement.write_text(
        '<OFX><ORG>TEST<CCSTMTRS><CURDEF>AUD<ACCTID>TEST-CARD'
        '<BANKTRANLIST>'
        '<STMTTRN><TRNTYPE>DEBIT<DTPOSTED>20260630<TRNAMT>-100.00'
        '<FITID>test-1<NAME>Purchase</STMTTRN>\n'
        f'<STMTTRN><TRNTYPE>DEBIT<DTPOSTED>20260630<TRNAMT>{second_amount}'
        '<FITID>test-1<NAME>Purchase</STMTTRN>'
        '</BANKTRANLIST></CCSTMTRS></OFX>', encoding='ascii')
    journal_path = tmp_path / 'journal.beancount'
    journal_path.write_text(
        '2026-01-01 open Liabilities:TestCard AUD\n'
        '  ofx_org: "TEST"\n'
        '  ofx_broker_id: ""\n'
        '  account_id: "TEST-CARD"\n'
        '  ofx_account_type: "cash_only"\n', encoding='ascii')
    journal = JournalEditor(str(journal_path))
    assert not journal.errors
    cache = tmp_path / 'ofx.cache'

    for cached in (False, True):
        status = []
        source = ofx.OfxSource([str(statement)], log_status=status.append,
                               cache_filename=str(cache))
        assert any(message.startswith('ofx: loading') for message in status) != cached
        results = SourceResults()
        source.prepare(journal, results)
        assert len(results.pending) == 1
        [transaction] = results.pending[0].entries
        [card_posting] = [posting for posting in transaction.postings
                          if posting.account == 'Liabilities:TestCard']
        assert card_posting.units == Amount(D('-100.00'), 'AUD')
        if second_amount == '-100.0':
            assert not results.messages
        else:
            assert len(results.messages) == 1
            [(severity, message, location)] = results.messages
            assert severity == 'error'
            assert 'test-1' in message
            assert '-100.00 AUD' in message and '-3.25 AUD' in message
            assert location == {'filename': str(statement), 'lineno': 2}


def test_comma_decimal_amounts(tmp_path):
    statement = tmp_path / 'bank.ofx'
    statement.write_text(
        '<OFX><BANKMSGSRSV1><STMTTRNRS><STMTRS><CURDEF>EUR'
        '<BANKACCTFROM><ACCTID>TEST</BANKACCTFROM><BANKTRANLIST>'
        '<STMTTRN><TRNTYPE>DEBIT<DTPOSTED>20260630<TRNAMT>-34,51'
        '<FITID>test-1<NAME>Purchase</STMTTRN>'
        '</BANKTRANLIST><LEDGERBAL><BALAMT>100,99<DTASOF>20260630</LEDGERBAL>'
        '</STMTRS></STMTTRNRS></BANKMSGSRSV1></OFX>', encoding='ascii')

    [statement] = ofx.ParsedOfxFile(set(), str(statement)).parsed_statements
    assert [t.total for t in statement.raw_transactions] == [D('-34.51')]
    assert [b.number for b in statement.raw_cash_balance_entries] == [D('100.99')]


@pytest.mark.parametrize('action, units, shares, total, cost', [
    ('BUYTOOPEN', '2', '100', '-250.65', D('125.00')),
    ('SELLTOOPEN', '-2', '10', '24.35', D('12.50')),
    ('BUYTOCLOSE', '2', '10', '-25.65', None),
    ('SELLTOCLOSE', '-2', '100', '249.35', None),
])
def test_option_premium_is_per_share(tmp_path, action, units, shares, total, cost):
    side = 'BUY' if action.startswith('BUY') else 'SELL'
    statement = tmp_path / 'options.ofx'
    statement.write_text(
        '<OFX><ORG>broker.test<INVSTMTMSGSRSV1><INVSTMTTRNRS><INVSTMTRS>'
        '<CURDEF>USD<INVACCTFROM><BROKERID>broker.test<ACCTID>TEST'
        '</INVACCTFROM><INVTRANLIST>'
        f'<{side}OPT><INV{side}><INVTRAN><FITID>trade-1<DTTRADE>20230119</INVTRAN>'
        '<SECID><UNIQUEID>TESTCUSIP<UNIQUEIDTYPE>CUSIP</SECID>'
        f'<UNITS>{units}<UNITPRICE>1.25<COMMISSION>0.65<TOTAL>{total}'
        f'<SUBACCTSEC>CASH<SUBACCTFUND>CASH</INV{side}>'
        f'<OPT{side}TYPE>{action}<SHPERCTRCT>{shares}</{side}OPT>'
        '</INVTRANLIST></INVSTMTRS></INVSTMTTRNRS></INVSTMTMSGSRSV1></OFX>',
        encoding='ascii')
    ledger = tmp_path / 'journal.beancount'
    ledger.write_text(
        '2023-01-01 open Assets:Brokerage\n'
        '  ofx_org: "broker.test"\n'
        '  ofx_broker_id: "broker.test"\n'
        '  account_id: "TEST"\n'
        '  ofx_account_type: "securities_and_cash"\n'
        '  commission_account: "Expenses:Commission"\n'
        '  capital_gains_account: "Income:CapitalGains"\n'
        '2023-01-01 commodity TEST\n'
        '  cusip: "TESTCUSIP"\n', encoding='ascii')

    journal = JournalEditor(str(ledger))
    assert not journal.errors
    source = ofx.OfxSource([str(statement)], log_status=lambda _: None)
    results = SourceResults()
    source.prepare(journal, results)
    assert not results.messages
    [pending] = results.pending
    [entry] = pending.entries
    postings = {p.account: p for p in entry.postings}
    option = postings['Assets:Brokerage:TEST']
    assert option.units == Amount(D(units), 'TEST')
    assert option.cost.number_per == cost
    assert option.price == Amount(D('1.25') * D(shares), 'USD')
    assert postings['Expenses:Commission'].units == Amount(D('0.65'), 'USD')
    assert postings['Assets:Brokerage:Cash'].units == Amount(D(total), 'USD')


def test_buyother_and_sellother(tmp_path):
    def trade(tag, fitid, units, total):
        buy_or_sell = 'INVSELL' if tag.startswith('SELL') else 'INVBUY'
        return (f'<{tag}><{buy_or_sell}><INVTRAN><FITID>{fitid}'
                '<DTTRADE>20230119</INVTRAN>'
                '<SECID><UNIQUEID>TESTCUSIP<UNIQUEIDTYPE>CUSIP</SECID>'
                f'<UNITS>{units}<UNITPRICE>10.00<TOTAL>{total}'
                f'<SUBACCTSEC>CASH<SUBACCTFUND>CASH</{buy_or_sell}>'
                f'</{tag}>')

    statement = tmp_path / 'brokerage.ofx'
    statement.write_text(
        '<OFX><ORG>broker.test<INVSTMTMSGSRSV1><INVSTMTTRNRS><INVSTMTRS>'
        '<CURDEF>USD<INVACCTFROM><BROKERID>broker.test<ACCTID>TEST'
        '</INVACCTFROM><INVTRANLIST>' +
        trade('BUYOTHER', 'buy-1', '5', '-50.00') +
        trade('SELLOTHER', 'sell-1', '-2', '20.00') +
        '</INVTRANLIST></INVSTMTRS></INVSTMTTRNRS></INVSTMTMSGSRSV1>'
        '<SECLISTMSGSRSV1><SECLIST><OTHERINFO><SECINFO><SECID>'
        '<UNIQUEID>TESTCUSIP<UNIQUEIDTYPE>CUSIP</SECID>'
        '<SECNAME>Test Security<TICKER>TEST</SECINFO></OTHERINFO>'
        '</SECLIST></SECLISTMSGSRSV1></OFX>', encoding='ascii')

    [parsed] = ofx.ParsedOfxFile(set(), str(statement)).parsed_statements
    assert [t.trantype for t in parsed.raw_transactions] == [
        'BUYOTHER', 'SELLOTHER']

    journal_path = tmp_path / 'journal.beancount'
    journal_path.write_text(
        '2023-01-01 open Assets:Brokerage\n'
        '  ofx_org: "broker.test"\n'
        '  ofx_broker_id: "broker.test"\n'
        '  account_id: "TEST"\n'
        '  ofx_account_type: "securities_only"\n'
        '  capital_gains_account: "Income:CapitalGains"\n'
        '2023-01-01 open Assets:Brokerage:TEST\n'
        '2023-01-01 commodity TEST\n'
        '  cusip: "TESTCUSIP"\n', encoding='ascii')
    journal = JournalEditor(str(journal_path))
    assert not journal.errors
    source = ofx.OfxSource([str(statement)], log_status=lambda _: None)
    results = SourceResults()
    source.prepare(journal, results)
    units = {}
    for result in results.pending:
        for entry in result.entries:
            for posting in getattr(entry, 'postings', []):
                if posting.account == 'Assets:Brokerage:TEST':
                    units[posting.meta['ofx_type']] = posting.units
    assert units == {
        'BUYOTHER': Amount(D('5'), 'TEST'),
        'SELLOTHER': Amount(D('-2'), 'TEST'),
    }
