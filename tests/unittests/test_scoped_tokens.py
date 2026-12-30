import json
import unittest
from types import SimpleNamespace
from unittest import mock
from urllib.parse import urlsplit

import requests

import tap_jira
from tap_jira.http import Client, JiraForbiddenError, JiraNotFoundError, JiraUnauthorizedError


CLOUD_ID = "1a11d016-8984-4c3e-b9ab-142dd06acb1b"
CONFIG = {
    "auth_type": "service_account_token",
    "username": "bot@example.com",
    "password": "token",
    "cloud_id": CLOUD_ID,
    "user_agent": "test",
}


def response(status=200, body=None):
    result = requests.Response()
    result.status_code = status
    result._content = json.dumps(body or {}).encode()
    result.url = "https://api.atlassian.com"
    result.request = requests.Request("GET", result.url).prepare()
    return result


class TestScopedTokens(unittest.TestCase):
    @mock.patch("tap_jira.http.requests.Session.send")
    def test_gateway_basic_auth_with_direct_cloud_id(self, send):
        send.side_effect = [response(), response(body={"deploymentType": "Cloud"})]
        client = Client(CONFIG)
        self.assertFalse(client.is_cloud)
        self.assertFalse(client.is_on_prem_instance)
        self.assertEqual(send.call_count, 2)
        request = send.call_args_list[0].args[0]
        self.assertEqual(request.url, "https://api.atlassian.com/ex/jira/{}/rest/api/2/myself".format(CLOUD_ID))
        self.assertEqual(request.headers["Authorization"], "Basic Ym90QGV4YW1wbGUuY29tOnRva2Vu")
        self.assertFalse(send.call_args_list[0].kwargs["allow_redirects"])

    @mock.patch("tap_jira.http.requests.get")
    @mock.patch("tap_jira.http.requests.Session.send")
    def test_lookup_is_anonymous_and_does_not_follow_redirects(self, send, get):
        get.return_value = response(body={"cloudId": CLOUD_ID})
        send.side_effect = [response(), response(body={"deploymentType": "Cloud"})]
        config = dict(CONFIG, base_url="https://example.atlassian.net/")
        del config["cloud_id"]
        client = Client(config)
        self.assertEqual(client.base_url, "https://api.atlassian.com/ex/jira/" + CLOUD_ID)
        get.assert_called_once()
        self.assertEqual(get.call_args.args[0], "https://example.atlassian.net/_edge/tenant_info")
        self.assertEqual(get.call_args.kwargs["timeout"], 300)
        self.assertFalse(get.call_args.kwargs["allow_redirects"])
        prepared = requests.Request("GET", "https://example.atlassian.net").prepare()
        get.call_args.kwargs["auth"](prepared)
        self.assertNotIn("Authorization", prepared.headers)

    @mock.patch("tap_jira.http.requests.get")
    @mock.patch("tap_jira.http.requests.Session.send")
    def test_lookup_accepts_site_without_scheme(self, send, get):
        get.return_value = response(body={"cloudId": CLOUD_ID})
        send.side_effect = [response(), response(body={"deploymentType": "Cloud"})]
        config = dict(CONFIG, base_url="example.atlassian.net")
        del config["cloud_id"]
        client = Client(config)
        self.assertEqual(client.base_url, "https://api.atlassian.com/ex/jira/" + CLOUD_ID)
        self.assertEqual(get.call_args.args[0], "https://example.atlassian.net/_edge/tenant_info")

    @mock.patch("tap_jira.http.requests.get")
    def test_rejects_untrusted_sites_before_lookup(self, get):
        for site in ("http://example.atlassian.net", "https://evil.com",
                     "https://example.atlassian.net.evil.com", "https://example.atlassian.net:443",
                     "https://user@example.atlassian.net", "https://example.atlassian.net/path",
                     "ftp://example.atlassian.net", "evil.com", "user@example.atlassian.net",
                     "example.atlassian.net/path"):
            config = dict(CONFIG, base_url=site)
            del config["cloud_id"]
            with self.subTest(site=site), self.assertRaisesRegex(ValueError, "site URL"):
                Client(config)
        get.assert_not_called()

    @mock.patch("tap_jira.http.requests.get")
    def test_failed_lookup_or_invalid_cloud_id_fails(self, get):
        config = dict(CONFIG, base_url="https://example.atlassian.net")
        del config["cloud_id"]
        for lookup in (response(302), response(500), response(body={"cloudId": "../admin"})):
            get.return_value = lookup
            with self.assertRaises(ValueError):
                Client(config)
        with self.assertRaisesRegex(ValueError, "Cloud ID UUID"):
            Client(dict(CONFIG, cloud_id="../../admin"))

    @mock.patch("tap_jira.http.requests.Session.send")
    def test_wrong_cloud_id_has_actionable_404(self, send):
        send.return_value = response(404)
        with self.assertRaisesRegex(JiraNotFoundError, "organization ID"):
            Client(CONFIG)

    @mock.patch("tap_jira.http.requests.Session.send")
    def test_scope_and_permission_hints(self, send):
        send.side_effect = [response(), response(), response(403, {"errorMessages": []}), response(401)]
        client = Client(CONFIG)
        with self.assertRaisesRegex(JiraForbiddenError, "read:group:jira"):
            client.request("users", "GET", "/rest/api/2/group/member")
        with self.assertRaisesRegex(JiraUnauthorizedError, "read:jira-work"):
            client.request("issues", "GET", "/rest/api/2/search/jql")

    @mock.patch("tap_jira.http.requests.Session.send")
    def test_scoped_404_with_keyword_arguments_gives_scope_hint(self, send):
        send.side_effect = [response(), response(), response(404)]
        client = Client(CONFIG)
        with self.assertRaisesRegex(JiraNotFoundError, "read:jira-work"):
            client.request("issues", method="GET", path="/rest/api/2/search/jql")

    @mock.patch("tap_jira.http.requests.Session.send")
    def test_myself_scope_hint_is_independent_of_stream(self, send):
        send.side_effect = [response(), response(), response(403)]
        client = Client(CONFIG)
        with self.assertRaisesRegex(JiraForbiddenError, "read:jira-user"):
            client.request("issues", "GET", "/rest/api/2/myself")

    @mock.patch("tap_jira.http.requests.Session.send")
    def test_missing_group_404_warns_about_scopes(self, send):
        send.side_effect = [response(), response(), response(404)]
        client = Client(CONFIG)
        with mock.patch("tap_jira.streams.Context.config", {"groups": "team"}):
            with mock.patch("tap_jira.streams.LOGGER.warning") as warning:
                tap_jira.streams_.Users("users", ["accountId"], "FULL_TABLE").probe_access(client)
        self.assertIn("read:group:jira", str(warning.call_args))

    @mock.patch("tap_jira.http.requests.Session.send")
    def test_scoped_timezone_lookup_reports_myself_scope(self, send):
        send.side_effect = [response(), response(), response(403)]
        client = Client(CONFIG)
        with mock.patch.object(tap_jira.Context, "client", client):
            with self.assertRaisesRegex(JiraForbiddenError, "read:jira-user"):
                tap_jira.Context.retrieve_timezone()

    @mock.patch("tap_jira.http.requests.Session.send")
    def test_scoped_discovery_excludes_forbidden_group_with_scope_hint(self, send):
        send.side_effect = [response(), response(), response(403)]
        client = Client(CONFIG)
        with mock.patch("tap_jira.streams.LOGGER.warning") as warning:
            self.assertFalse(tap_jira.streams_.GROUPS.check_access(client))
        self.assertIn("read:jira-user", str(warning.call_args))

    @mock.patch("tap_jira.http.requests.Session.send")
    def test_scoped_discovery_excludes_unauthorized_streams(self, send):
        def replies(request, **_kwargs):
            path = urlsplit(request.url).path.split(CLOUD_ID, 1)[1]
            if path in ("/rest/api/2/role", "/rest/api/2/group/member"):
                return response(401)
            if path == "/rest/api/2/group/bulk":
                return response(body={"values": [{"groupId": "g1"}]})
            return response(body={"deploymentType": "Cloud"})

        send.side_effect = replies
        client = Client(CONFIG)
        with mock.patch.object(tap_jira.Context, "client", client), \
             mock.patch.object(tap_jira.Context, "config", {}), \
             mock.patch("tap_jira.LOGGER.warning") as warning:
            ids = {s.tap_stream_id for s in tap_jira.discover(client).streams}
        self.assertTrue({"projects", "issues", "worklogs", "groups"} <= ids)
        self.assertTrue({"roles", "users", "group_users"}.isdisjoint(ids))
        self.assertIn("manage:jira-configuration", str(warning.call_args_list))

    @mock.patch("tap_jira.http.requests.Session.send")
    def test_missing_myself_access_excludes_issue_streams_and_syncs_others(self, send):
        def replies(request, **_kwargs):
            path = urlsplit(request.url).path.split(CLOUD_ID, 1)[1]
            if path in ("/rest/api/2/myself", "/rest/api/2/group/member",
                        "/rest/api/2/group/bulk"):
                return response(401)
            return response(body={"deploymentType": "Cloud"})

        send.side_effect = replies
        client = Client(CONFIG)
        with mock.patch.object(tap_jira.Context, "client", client), \
             mock.patch.object(tap_jira.Context, "config", {}):
            catalog = tap_jira.discover(client)
        ids = {s.tap_stream_id for s in catalog.streams}
        self.assertTrue({"projects", "worklogs"} <= ids)
        self.assertTrue({"issues", "issue_comments", "changelogs", "issue_transitions",
                         "users", "groups", "group_users"}.isdisjoint(ids))

    def test_existing_catalog_skips_issues_without_timezone(self):
        issues = SimpleNamespace(tap_stream_id="issues", indirect_stream=False, sync=mock.Mock())
        child = SimpleNamespace(tap_stream_id="issue_comments", indirect_stream=True, sync=mock.Mock())
        worklogs = SimpleNamespace(tap_stream_id="worklogs", indirect_stream=False, sync=mock.Mock())
        client = SimpleNamespace(is_scoped_token=True, scoped_myself_accessible=False)
        with mock.patch.multiple(tap_jira.Context, client=client, state={}), \
             mock.patch.object(tap_jira.Context, "is_selected", return_value=True), \
             mock.patch.object(tap_jira.Context, "get_catalog_entry", return_value=object()), \
             mock.patch.object(tap_jira.streams_, "ALL_STREAMS", [issues, child, worklogs]), \
             mock.patch.object(tap_jira.streams_, "validate_dependencies"), \
             mock.patch.object(tap_jira, "output_schema"), \
             mock.patch.object(tap_jira.singer, "write_state"):
            tap_jira.sync()
        issues.sync.assert_not_called()
        child.sync.assert_not_called()
        worklogs.sync.assert_called_once()

    def test_existing_authentication_still_fails_on_discovery_401(self):
        client = mock.Mock(is_scoped_token=False, is_on_prem_instance=False)
        client.request.side_effect = JiraUnauthorizedError("HTTP-error-code: 401")
        with mock.patch.object(tap_jira.Context, "client", client):
            with self.assertRaises(JiraUnauthorizedError):
                tap_jira.discover(client)

    @mock.patch("tap_jira.http.requests.Session.send")
    def test_invalid_scoped_credentials_do_not_pass_connection_check(self, send):
        send.return_value = response(401)
        with self.assertRaisesRegex(JiraUnauthorizedError, "read:jira-user"):
            Client(CONFIG)

    @mock.patch("tap_jira.http.Client.test_credentials_are_authorized")
    @mock.patch("tap_jira.http.Client.refresh_credentials")
    def test_existing_oauth_still_uses_bearer_gateway(self, refresh, test_auth):
        config = {"oauth_client_id": "id", "cloud_id": CLOUD_ID, "access_token": "access"}
        client = Client(config)
        self.assertTrue(client.is_cloud)
        self.assertFalse(client.is_scoped_token)
        self.assertEqual(client.url("/rest/api/2/myself"),
                         "https://api.atlassian.com/ex/jira/{}/rest/api/2/myself".format(CLOUD_ID))
        self.assertEqual(client._headers({})["Authorization"], "Bearer access")
        refresh.assert_called_once()
        test_auth.assert_called_once()

    @mock.patch("tap_jira.http.requests.Session.send")
    def test_existing_basic_credentials_still_use_site_url(self, send):
        send.side_effect = [response(), response(body={"deploymentType": "Server"})]
        config = {"username": "user", "password": "password",
                  "base_url": "https://jira.example.com", "user_agent": "test"}
        client = Client(config)
        self.assertTrue(client.is_on_prem_instance)
        self.assertEqual(send.call_args_list[0].args[0].url, "https://jira.example.com/rest/api/2/myself")
        self.assertNotIn("allow_redirects", send.call_args_list[0].kwargs)

    @mock.patch("tap_jira.utils.parse_args")
    def test_scoped_config_has_no_required_site_when_cloud_id_provided(self, parse_args):
        args = mock.Mock(config=CONFIG)
        parse_args.return_value = args
        self.assertIs(tap_jira.get_args(), args)
        parse_args.assert_has_calls([mock.call([]), mock.call(tap_jira.REQUIRED_CONFIG_KEYS_SCOPED)])


if __name__ == "__main__":
    unittest.main()
