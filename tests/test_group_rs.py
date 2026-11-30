import copy
import datetime as dt
from pathlib import Path
import tempfile
import unittest
from unittest.mock import MagicMock, patch

import numpy as np
import pandas as pd

from src.group_rs import MODEL_VERSION, build_group_rs_snapshot, add_group_rs_changes
from src.universe import UniverseTicker
from src.webapp.repositories.group_rs_repository import GroupRsRepository
from src.webapp.services.group_rs_service import GroupRsService
from scripts.build_group_rs import saved_tt_members


def fixture():
    index = pd.bdate_range('2025-01-01', periods=280)
    universe = [UniverseTicker(f'A{i}', 'S1', 'I1') for i in range(5)] + [UniverseTicker(f'B{i}', 'S2', 'I2') for i in range(5)] + [UniverseTicker('SMALL', 'S2', 'Small')]
    frames = {t.symbol:pd.DataFrame({'Close':np.linspace(100, 180 if t.industry=='I1' else 110, len(index))},index=index) for t in universe}
    frames['SPY'] = pd.DataFrame({'Close':np.linspace(100,120,len(index))},index=index)
    return universe, frames, index[-1].date()


def snapshot():
    u,f,day=fixture()
    return build_group_rs_snapshot(u,f,as_of_date=day,tt_tickers={'A0'},tt_run_id=7)


class GroupRsTests(unittest.TestCase):
    def test_equal_weights_levels_small_groups_and_tt(self):
        s=snapshot();i1=next(g for g in s['groups'] if g['name']=='I1');i2=next(g for g in s['groups'] if g['name']=='I2');small=next(g for g in s['groups'] if g['name']=='Small')
        self.assertEqual((i1['rank'],i1['rs_percentile'],i2['rs_percentile']),(1,99,0))
        self.assertAlmostEqual(i1['mean_rs_rating'],sum(m['rs_rating'] for m in s['members'] if m['industry']=='I1')/5)
        self.assertEqual(i1['tt_pct'],20);self.assertIsNone(small['rank']);self.assertIsNone(small['rs_percentile'])
        self.assertEqual(s['universe_count'],s['valid_count']+s['excluded_count'])
        self.assertEqual(next(g for g in s['groups'] if g['level']=='sector' and g['name']=='S1')['rs_percentile'],99)

    def test_missing_and_future_bars_not_silently_used(self):
        u,f,day=fixture();f['A0']=f['A0'].iloc[:-1];f['A1']=f['A1'].tail(252);f['A2']=pd.concat([f['A2'],pd.DataFrame({'Close':[999999.]},index=[pd.Timestamp(day)+pd.Timedelta(days=7)])])
        s=build_group_rs_snapshot(u,f,as_of_date=day)
        self.assertEqual({r['ticker']:r['reason'] for r in s['excluded']},{'A0':'missing_target_session','A1':'short_history'})
        self.assertFalse(s['tt_available']);self.assertTrue(all(g['tt_pct'] is None for g in s['groups']))
        self.assertLess(next(m for m in s['members'] if m['ticker']=='A2')['rs_score'],200)
        f['SPY']=f['SPY'].iloc[:-1]
        with self.assertRaisesRegex(ValueError,'requested session'):build_group_rs_snapshot(u,f,as_of_date=day)

    def test_ties_single_rank_group_and_duplicate_symbol(self):
        u,f,day=fixture()
        for t in u:f[t.symbol]=f['SPY'].copy()
        s=build_group_rs_snapshot(u,f,as_of_date=day)
        eligible=[r for r in s['groups'] if r['eligible']]
        self.assertTrue(all(r['rank']==1.5 and r['rs_percentile']==49.5 for r in eligible))
        s=build_group_rs_snapshot(u[:5],f,as_of_date=day)
        self.assertTrue(all(g['rs_percentile'] is None for g in s['groups']))
        with self.assertRaisesRegex(ValueError,'Duplicate'):build_group_rs_snapshot(u+[u[0]],f,as_of_date=day)

    def test_exact_session_changes_version_and_membership(self):
        current=snapshot();prior=copy.deepcopy(current);date=current['comparison_dates']['5'];prior['session']=date
        prior['groups'][0]['rank']=3;prior['groups'][0]['members']=['NEW']
        result=add_group_rs_changes(current,{date:prior})
        self.assertEqual(result['groups'][0]['changes']['5']['rank_improvement'],2)
        self.assertTrue(result['groups'][0]['changes']['5']['membership_changed'])
        self.assertIsNone(result['groups'][0]['changes']['1'])
        self.assertNotIn('changes',current['groups'][0])
        prior['model_version']='old';self.assertIsNone(add_group_rs_changes(current,{date:prior})['groups'][0]['changes']['5'])
        prior['model_version']=MODEL_VERSION;prior['rs_algorithm_hash']='different'
        self.assertIsNone(add_group_rs_changes(current,{date:prior})['groups'][0]['changes']['5'])

    def test_repository_rerun_replaces_and_service_exact_date(self):
        with tempfile.TemporaryDirectory() as tmp:
            repo=GroupRsRepository(artifacts_dir=Path(tmp));s=snapshot();repo.save(s)
            s['tt_run_id']=8;repo.save(s)
            self.assertEqual(repo.dates(),[s['session']]);self.assertEqual(repo.load(s['session'])['tt_run_id'],8)
            service=GroupRsService(repo);self.assertTrue(service.get_payload()['available'])
            self.assertFalse(service.get_payload('2001-01-01')['available'])
            with self.assertRaises(ValueError):repo.load('../secret')
            s['model_version']='old'
            with self.assertRaises(ValueError):repo.save(s)

    def test_database_save_failure_is_not_file_success(self):
        with tempfile.TemporaryDirectory() as tmp, patch('psycopg.connect',side_effect=RuntimeError('DB failed')):
            repo=GroupRsRepository(database_url='postgres://fake',artifacts_dir=Path(tmp))
            with self.assertRaisesRegex(RuntimeError,'DB failed'):repo.save(snapshot())
            self.assertFalse(repo.folder.exists())

    def test_saved_tt_requires_full_same_session_batch(self):
        history=MagicMock();history.list_runs.return_value=[dict(id=1,hit_count=1,result_summary_json={'total_tickers':1})]
        self.assertEqual(saved_tt_members(history,dt.date(2026,11,27),100),(None,None))
        history.list_runs.return_value=[dict(id=2,hit_count=1,result_summary_json={'total_tickers':100})];history.get_run.return_value={'hits':[{'ticker':'A','passed':True}]}
        self.assertEqual(saved_tt_members(history,dt.date(2026,11,27),100),({'A'},2))
        history.get_run.return_value={'hits':[{'ticker':'A','passed':True},{'ticker':'FAIL','passed':False}]}
        self.assertEqual(saved_tt_members(history,dt.date(2026,11,27),100),({'A'},2))
        history.get_run.return_value={'hits':[]};self.assertEqual(saved_tt_members(history,dt.date(2026,11,27),100),(None,None))

    def test_run_action_command_and_schedule_price_dependency(self):
        from src.webapp.services.run_service import RunService
        from src.webapp.services.scheduled_job_service import ScheduledJobService
        with tempfile.TemporaryDirectory() as tmp:
            run=RunService(project_root=Path(tmp));command=run.build_command('build_group_rs',{'as_of_date':'2026-11-27'})
            self.assertIn('2026-11-27',command);self.assertTrue(any(x.endswith('build_group_rs.py') for x in command))
            self.assertEqual(run._job_type_for_action('build_group_rs'),'admin_sync')
            scheduler=ScheduledJobService(project_root=Path(tmp),run_service=run)
            job=dict(action_id='build_group_rs',enabled=True,cron_tz='America/New_York',cron_expr='30 20 * * 1-5')
            with self.assertRaisesRegex(ValueError,'price reload|Reload Postgres'):scheduler._with_required_price_reload_dependency(job,jobs=[],strict=True)

    def test_cli_exact_session_reaches_repository_and_missing_day_fails(self):
        from types import SimpleNamespace
        from scripts import build_group_rs as cli
        u,f,day=fixture()
        with tempfile.TemporaryDirectory() as tmp, patch.object(cli,'load_app_config',return_value=SimpleNamespace(benchmark_ticker='SPY')), patch.object(cli,'load_webapp_config',return_value=SimpleNamespace(database_url='postgres://test',artifacts_dir=Path(tmp))), patch.object(cli,'load_universe',return_value=u), patch.object(cli,'load_many_ticker_windows',return_value=f), patch.object(cli,'saved_tt_members',return_value=({'A0'},7)), patch.object(cli,'GroupRsRepository') as repository:
            self.assertEqual(cli.main(['--as-of-date',day.isoformat()]),0)
            saved=repository.return_value.save.call_args.args[0]
            self.assertEqual(saved['session'],day.isoformat());self.assertTrue(saved['tt_available'])
            f['SPY']=f['SPY'].iloc[:-1]
            with self.assertRaisesRegex(ValueError,'requested session'):cli.main(['--as-of-date',day.isoformat()])
            self.assertEqual(repository.return_value.save.call_count,1)
