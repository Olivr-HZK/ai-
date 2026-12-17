from itertools import count
from unittest.mock import Mock

import pytest

from ua_workflows import guangdada_headless_ui as ui


def normalized_context(start, end, country='日本'):
    return {'inputs': [{'label': '开始日期', 'value': start}, {'label': '结束日期', 'value': end}],
            'query': [['country', country], ['dateStart', start], ['dateEnd', end]],
            'selected': [], 'chips': []}


@pytest.mark.parametrize('failure', [None, 'shortcut-mirror', 'empty-no-pagination', 'missing', 'duplicate', 'no-effect', 'non-date-change', 'wrong-sort'])
def test_weekly_preset_selection_and_date_readback(tmp_path, monkeypatch, failure):
    target = '2026-12-02'
    current = {'dates': ['2026-11-01', '2026-11-30'], 'preset': False, 'menu_open': False}
    item, page, bridge = Mock(), Mock(), Mock()
    item.is_visible.return_value = True

    def context():
        country = '美国' if current['preset'] else '全部'
        if current['dates'] == [target, target] and failure == 'non-date-change':
            country = '日本'
        return normalized_context(*current['dates'], country=country)

    def lookup(method, tab):
        if method == 'context':
            return context()
        if method == 'scan':
            cards = [] if failure == 'empty-no-pagination' else ['ad']
            return {'newestFirst': failure != 'wrong-sort', 'pageNumber': 1, 'cardKeys': cards}
        if method == 'access':
            return {'blocked': False}
        if method == 'pagination':
            assert failure != 'empty-no-pagination'
            return {'hasNext': False}
        raise AssertionError(method)

    bridge.call.side_effect = lookup
    item.click.side_effect = lambda: current.update(preset=failure != 'no-effect')
    item.evaluate.return_value = False
    page.locator.return_value.all.return_value = []
    group = Mock()
    group.is_visible.return_value = True
    empty = Mock()
    empty.is_visible.return_value = True
    empty.inner_text.return_value = '暂无数据'
    group.click.side_effect = lambda: current.update(menu_open=True)

    def nodes(label, **kwargs):
        locator = Mock()
        values = ([item, item] if failure == 'duplicate' else [] if failure == 'missing' else [item])
        if failure == 'shortcut-mirror':
            values = [item, item] if current['menu_open'] else []
        if failure == 'empty-no-pagination' and '暂无数据' in str(label):
            locator.all.return_value = [empty]
        else:
            locator.all.return_value = values if label == ui.WEEKLY_PRESET['preset'] else [group]
        return locator

    page.get_by_text.side_effect = nodes
    menu = Mock()
    menu.all.return_value = [] if failure == 'missing' else [item]
    page.locator.return_value.get_by_text.return_value = menu
    worker = ui.PresetUI(page, bridge, 0, timeout=10)
    worker.category = Mock()
    worker.read_dates = lambda: current['dates']
    worker.set_date = lambda value: current.update(dates=[value, value])
    ticks = count()
    monkeypatch.setattr(ui.time, 'monotonic', lambda: next(ticks) * 3)
    approved = ui.preset_filter_digest(normalized_context(*current['dates'], country='美国'), current['dates'])
    if failure and failure not in ('shortcut-mirror','empty-no-pagination'):
        with pytest.raises(ui.PreparationError):
            worker.prepare(ui.WEEKLY_PRESET, target, tmp_path, approved_filter_sha256=approved)
    else:
        proof = worker.prepare(ui.WEEKLY_PRESET, target, tmp_path, approved_filter_sha256=approved)
        assert proof['date_start'] == proof['date_end'] == target
        assert proof['filter_sha256'] == approved
        assert proof['cardKeys'] == ([] if failure == 'empty-no-pagination' else ['ad'])
        assert proof['verified_empty'] is (failure == 'empty-no-pagination')
        assert proof['preset'] == 'afizzy周采集工具'


def test_estimate_order_excludes_dates_and_continues_to_last_page(tmp_path):
    from ua_workflows import guangdada_direct as direct
    from ua_workflows import social_chat_browser_daily as daily

    date = '2026-11-23'
    pages = [
        {'pageNumber': 1, 'cardKeys': ['old'], 'cardDates': [{'date': '2026-11-22', 'source': 'visible_card_date_range'}],
         'items': [{'cardIndex': 1, 'adId': 'old', 'kind': 'image', 'url': 'https://fixture.invalid/old.png'}], 'missing': []},
        {'pageNumber': 2, 'cardKeys': ['new'], 'cardDates': [{'date': date, 'source': 'visible_card_date_range'}],
         'items': [{'cardIndex': 1, 'adId': 'new', 'kind': 'image', 'url': 'https://fixture.invalid/new.png'}], 'missing': []},
    ]
    reader = Mock()
    reader.wait_page.side_effect = pages
    def call(method, **kwargs):
        if method == 'context':
            return {'frozen': True}
        action, anchor = kwargs['args']
        if action == 'read':
            return {'hasNext': anchor['pageNumber'] == 1}
        return {'clicked': True}
    reader.call.side_effect = call
    state = {'context': {'frozen': True}, 'preset': ui.WEEKLY_PRESET, 'sort_mode': 'estimate-full'}
    journal = tmp_path / 'collector.json'
    direct.collect(reader, state, journal, date)
    proof = daily.load(journal)
    assert proof['stop_reason'] == 'last-page'
    assert [p['pageNumber'] for p in proof['completed_pages']] == [1, 2]
    assert proof['rows'][0]['state'] == 'dateExcluded'
    assert proof['rows'][1]['firstDiscovered'] == date


def test_weekly_fingerprint_ignores_only_date_controls():
    preset = normalized_context('', '', country='美国')
    preset['inputs'].append({'label': 'time_range', 'value': '30', 'checked': True})
    preset['selected'].append({'text': '30天', 'label': '', 'value': ''})
    custom = normalized_context('2026-11-23', '2026-11-23', country='美国')
    preset['query'] = [['country', '美国']]
    custom['query'] = [['country', '美国']]
    approved = ui.preset_filter_digest(preset, ['', ''])
    assert ui.preset_filter_digest(custom, ['2026-11-23'] * 2) == approved
    assert ui.preset_filter_digest({**custom, 'query': [['country', '日本']]}, ['2026-11-23'] * 2) != approved


def test_apply_original_30_day_preset_never_sets_dates(tmp_path, monkeypatch):
    ctx = normalized_context('', '')
    ctx['inputs'].append({'label': 'time_range', 'value': '30', 'checked': True})
    ctx['selected'].append({'text': '30天', 'label': '', 'value': ''})
    page, bridge = Mock(), Mock()
    page.locator.return_value.all.return_value = []
    sort = {'status': 'other-sort', 'selectedLabel': '展示估值'}
    payload = {'newestFirst': False, 'sortState': sort, 'cardKeys': ['ad'], 'pageNumber': 1}
    bridge.call.side_effect = lambda method, _: {'access': {'blocked': False}, 'context': ctx, 'scan': payload}[method]
    worker = ui.PresetUI(page, bridge, 0, timeout=10)
    worker.apply_preset = Mock(return_value='fixture')
    worker.category = Mock()
    worker.read_dates = lambda: ['', '']
    worker.set_date = Mock(side_effect=AssertionError('Original preset mode cannot set custom dates'))
    ticks = count()
    monkeypatch.setattr(ui.time, 'monotonic', lambda: next(ticks) * 3)
    proof = worker.prepare(ui.WEEKLY_PRESET, '2026-12-04', tmp_path, use_preset_dates=True,
                           sort_mode='estimate-full', approved_filter_sha256=ui.preset_filter_digest(ctx, ['', '']))
    worker.set_date.assert_not_called()
    assert proof['preset_dates'] == {'range_option': '30', 'custom_dates': ['', '']}
    assert proof['sort_state'] == sort


def test_weekly_recovery_verifies_pages_in_order():
    from ua_workflows.guangdada_direct import Paused, restore_weekly_page

    pages = [{'pageNumber': page, 'cardKeys': [str(page)]} for page in range(1,4)]
    state = {'completed_pages': pages[:2], 'pending_page': pages[-1]}
    reader = Mock()
    reader.wait_page.side_effect = pages
    reader.call.return_value = {'clicked':True}
    assert restore_weekly_page(reader,state,pages[0]) == pages[-1]
    assert [c.kwargs['args'] for c in reader.call.call_args_list] == [
        ['next',pages[0]], ['next',pages[1]]]
    reader = Mock()
    reader.wait_page.side_effect = [{**pages[0], 'cardKeys':['changed']}]
    with pytest.raises(Paused,match='已确认断点'):
        restore_weekly_page(reader,state,pages[0])
    reader.call.assert_not_called()


def test_preset_download_retry_leaves_source_restrictions_held():
    from ua_workflows.guangdada_direct import retryable_weekly_failure

    assert retryable_weekly_failure({'state': 'failed', 'reason': 'ConnectionError'})
    for reason in ('Video unavailable. Removed by the uploader.',
                   "Sign in to confirm you're human."):
        assert not retryable_weekly_failure({'state': 'failed', 'reason': reason})
    assert not retryable_weekly_failure({'state': 'missing', 'reason': 'No visible original'})


def test_weekly_preset_ignores_only_input_and_selected_order():
    context = normalized_context('', '')
    context['inputs'] += [{'label': '国家', 'value': '美国'}, {'label': '新广告', 'checked': True}]
    context['selected'] = [{'label': '', 'text': '新广告'}, {'label': '', 'text': '美国'}]
    reordered = {**context, 'inputs': list(reversed(context['inputs'])),
                 'selected': list(reversed(context['selected']))}
    approved = ui.preset_filter_digest(context, ['', ''], order_invariant=True)
    assert ui.preset_filter_digest(reordered, ['', ''], order_invariant=True) == approved
    reordered['inputs'][0] = {'label': '新广告', 'checked': False}
    assert ui.preset_filter_digest(reordered, ['', ''], order_invariant=True) != approved
