from unittest.mock import Mock
import pandas as pd
import pytest
from megaton_lib import megaton_client as mc
from megaton_lib.params_validator import validate_params
from megaton_lib.query_runner import execute_query_params, QueryExecutors


BASE = dict(schema_version='1.0', source='gsc',site_url='https://example.com/',
            date_range={'start':'2026-11-01','end':'2026-11-30'},dimensions=['date'],
            scope='generativeAi',type='web',data_state='final',aggregation_type='auto')


@pytest.mark.parametrize('change',[{'scope':'wrong'},{'type':'wrong'},{'type':'image'},
    {'dimensions':['query']},{'dimensions':['searchAppearance']},{'filter':'query:contains:test'},
    {'data_state':'bogus'},{'aggregation_type':'bogus'}])
def test_invalid_scope_combinations_are_rejected(change):
    _, errors=validate_params({**BASE,**change})
    assert errors


def test_runner_passes_scope_type_and_filters():
    fn=Mock(return_value=pd.DataFrame({'date':['2026-11-01'],'clicks':[1],'impressions':[10],'ctr':[.1]}))
    runners=QueryExecutors(query_ga4=Mock(),query_gsc=fn,query_aa=Mock(),query_bq=Mock())
    result=execute_query_params({**BASE,'filter':'page:contains:https://example.com/jp/'},executors=runners)
    assert list(result.df)==['date','clicks','impressions','ctr']
    assert all(fn.call_args.kwargs[k]==BASE[k] for k in ('scope','type','data_state','aggregation_type'))
    assert fn.call_args.kwargs['dimension_filter'][0]['dimension']=='page'


def test_query_gsc_passes_contract_without_oauth_scope_change(monkeypatch):
    mg=object();route=Mock(return_value=mg)
    monkeypatch.setattr(mc,'get_megaton_for_site',route)
    df=pd.DataFrame({'clicks':[1],'impressions':[10],'ctr':[.1]})
    delegate=Mock(return_value=Mock(df=df))
    monkeypatch.setattr(mc,'run_query',delegate)
    monkeypatch.setattr(mc,'_checked_query_frame',lambda result,**kw:result.df)
    result=mc.query_gsc('https://example.com/','2026-11-01','2026-11-30',['date'],scope='generativeAi',type='web')
    assert result is df
    request=delegate.call_args.args[0]
    assert request['scope']=='generativeAi' and request['type']=='web'
    assert delegate.call_args.kwargs['client'] is mg
    route.assert_called_once()


def test_defaults_preserve_old_core_payload(monkeypatch):
    monkeypatch.setattr(mc,'get_megaton_for_site',lambda _:object())
    delegate=Mock(return_value=Mock(df=pd.DataFrame()))
    monkeypatch.setattr(mc,'run_query',delegate)
    monkeypatch.setattr(mc,'_checked_query_frame',lambda result,**kw:result.df)
    mc.query_gsc('https://example.com/','2026-11-01','2026-11-30',['query'])
    assert 'scope' not in delegate.call_args.args[0]


def test_json_schema_has_same_scope_options():
    import json
    from pathlib import Path
    import jsonschema
    schema=json.loads((Path(__file__).parents[1]/'schemas/query-params.schema.json').read_text())
    jsonschema.validate(BASE,schema)
    for change in ({'scope':'bad'}, {'dimensions':['query']}, {'type':'image'}):
        with pytest.raises(jsonschema.ValidationError):
            jsonschema.validate({**BASE,**change},schema)
    jsonschema.validate({**BASE,'dimensions':[]},schema)
