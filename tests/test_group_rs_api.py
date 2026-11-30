from pathlib import Path
import tempfile
import unittest
from fastapi.testclient import TestClient
from web.app import app
from web.dependencies import get_current_principal, get_group_rs_service
from src.webapp.access_control import anonymous_principal, principal_for_user
from src.webapp.repositories.group_rs_repository import GroupRsRepository
from src.webapp.services.group_rs_service import GroupRsService
from test_group_rs import snapshot


class GroupRsApiTests(unittest.TestCase):
    def test_auth_latest_exact_date_and_invalid_date(self):
        with tempfile.TemporaryDirectory() as tmp:
            repo=GroupRsRepository(artifacts_dir=Path(tmp));s=snapshot();repo.save(s)
            app.dependency_overrides[get_group_rs_service]=lambda:GroupRsService(repo)
            app.dependency_overrides[get_current_principal]=anonymous_principal
            try:
                client=TestClient(app);self.assertEqual(client.get('/api/group-rs').status_code,401)
                app.dependency_overrides[get_current_principal]=lambda:principal_for_user(user_id=8,email='member@example.com',role='premium',is_active=True)
                r=client.get('/api/group-rs');self.assertEqual(r.status_code,200);self.assertEqual(r.json()['session'],s['session'])
                self.assertFalse(client.get('/api/group-rs?asOfDate=2001-01-01').json()['available'])
                self.assertEqual(client.get('/api/group-rs?asOfDate=invalid').status_code,422)
            finally:app.dependency_overrides.clear()
