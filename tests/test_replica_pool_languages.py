from unittest.mock import patch

import pytest

from scripts import replica_pool_run as pool
from ua_workflows.replica_pool_languages import Feishu, PoolFeishu, target_languages


@pytest.mark.parametrize('method,path,container', [
    ('POST', '/search', 'items'), ('POST', '/batch_get', 'records'), ('GET', '/row133', 'record'),
])
def test_pool_reads_renamed_fields_by_id(method, path, container):
    client = object.__new__(PoolFeishu)
    schema = [{'field_id': 'fldWvbQgNT', 'type': 3, 'field_name': '目标语言（不选就默认原语言）'},
              {'field_id': 'fldhz2oRl8', 'type': 4, 'field_name': '改名后的多选'}]
    row = {'fields': {'目标语言（不选就默认原语言）': '德语', '目标语言': ['英语']}}
    result = {container: row if container == 'record' else [row]}
    route = f'bitable/v1/apps/app/tables/{pool.POOL}'
    with patch.object(Feishu, 'call', side_effect=[{'items': schema}, result]) as api:
        client.call(method, route + '/records' + path)
    assert api.call_args_list[0].args[:2] == ('GET', route + '/fields')
    assert [pool.LANG[x] for x in target_languages(row['fields'])] == ['de']
    assert pool.fingerprint(row['fields'])[2] == '德语'


def test_multi_selection_matches_duplicate_and_execution():
    f = {'目标语言': ['日语', '韩语'], '目标语言（单选）': '德语'}
    assert target_languages(f) == ['日语', '韩语']
    assert pool.fingerprint(f)[2] == '日语、韩语'
    assert not target_languages({})


def test_missing_stable_field_stops_before_read():
    client = object.__new__(PoolFeishu)
    with patch.object(Feishu, 'call', return_value={'items': []}) as api:
        with pytest.raises(ValueError, match='fldWvbQgNT'):
            client.call('POST', f'bitable/v1/apps/app/tables/{pool.POOL}/records/search')
    assert api.call_count == 1
