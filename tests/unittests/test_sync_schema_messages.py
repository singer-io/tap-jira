import unittest
from unittest import mock
from unittest.mock import Mock

from singer.catalog import Catalog

import tap_jira
from tap_jira import streams
from tap_jira.context import Context
from tap_jira.http import JiraForbiddenError

ALL_IDS = [s.tap_stream_id for s in streams.ALL_STREAMS]


def forbidden_for(*path_fragments):
    """`client.request` stand-in: 403 for matching paths, empty JSON otherwise."""
    def _request(tap_stream_id, method, path, **kwargs):
        if any(fragment in path for fragment in path_fragments):
            raise JiraForbiddenError("HTTP-error-code: 403, Error: forbidden")
        return {}
    return _request


class SyncSchemaMessagesBase(unittest.TestCase):
    """Runs the real discovery, feeds its catalog back into the real `sync()`
    and records the SCHEMA messages, as a connection does."""

    def setUp(self):
        users_stream = next(s for s in streams.ALL_STREAMS if s.tap_stream_id == "users")
        self._users_stream = users_stream
        self._original_users_pk_fields = list(users_stream.pk_fields)

        client_patcher = mock.patch("tap_jira.Context.client")
        self.client = client_patcher.start()
        self.addCleanup(client_patcher.stop)
        self.client.is_on_prem_instance = False

    def tearDown(self):
        self._users_stream.pk_fields = self._original_users_pk_fields

    def discovered_catalog_dict(self, side_effect=None):
        self.client.request.side_effect = side_effect or forbidden_for()
        # Round-trip through a dict, like the catalog a connection passes to sync
        return tap_jira.discover(self.client).to_dict()

    def schema_stream_ids_from_sync(self, catalog_dict):
        catalog = Catalog.from_dict(catalog_dict)
        with mock.patch.multiple(Context, catalog=catalog, stream_map={}, state={}), \
             mock.patch("singer.write_state"), \
             mock.patch("singer.write_schema") as write_schema:
            tap_jira.sync()
        return [call.args[0] for call in write_schema.call_args_list]


class TestSchemaOnlyForCatalogStreams(SyncSchemaMessagesBase):

    def test_stream_excluded_by_discovery_gets_no_schema(self):
        catalog = self.discovered_catalog_dict(forbidden_for("/rest/api/2/role"))
        self.assertNotIn("roles", [s["tap_stream_id"] for s in catalog["streams"]])

        emitted = self.schema_stream_ids_from_sync(catalog)

        self.assertNotIn("roles", emitted)
        self.assertEqual(emitted, [i for i in ALL_IDS if i != "roles"])

    def test_excluded_parent_and_its_children_get_no_schema(self):
        catalog = self.discovered_catalog_dict(forbidden_for("/rest/api/2/search/jql"))

        emitted = self.schema_stream_ids_from_sync(catalog)

        for stream_id in ("issues", "issue_comments", "changelogs", "issue_transitions"):
            self.assertNotIn(stream_id, emitted)
        self.assertIn("projects", emitted)
        self.assertIn("versions", emitted)

    def test_several_excluded_streams(self):
        catalog = self.discovered_catalog_dict(
            forbidden_for("/rest/api/2/role", "/rest/api/2/resolution", "/rest/api/2/worklog"))

        emitted = self.schema_stream_ids_from_sync(catalog)

        self.assertEqual(emitted, [i for i in ALL_IDS
                                   if i not in ("roles", "resolutions", "worklogs")])

    def test_on_prem_gets_no_schema_for_cloud_only_streams(self):
        self.client.is_on_prem_instance = True
        catalog = self.discovered_catalog_dict()

        emitted = self.schema_stream_ids_from_sync(catalog)

        self.assertNotIn("groups", emitted)
        self.assertNotIn("group_users", emitted)
        self.assertEqual(emitted, [i for i in ALL_IDS if i not in ("groups", "group_users")])

    def test_emitted_schemas_are_exactly_the_catalog_streams(self):
        catalog = self.discovered_catalog_dict(forbidden_for("/rest/api/2/role"))

        emitted = self.schema_stream_ids_from_sync(catalog)

        self.assertCountEqual(emitted, [s["tap_stream_id"] for s in catalog["streams"]])


class TestSchemaForCompleteCatalog(SyncSchemaMessagesBase):
    """Behaviour is unchanged when nothing was excluded."""

    def test_every_stream_gets_one_schema_in_order(self):
        catalog = self.discovered_catalog_dict()

        emitted = self.schema_stream_ids_from_sync(catalog)

        self.assertEqual(emitted, ALL_IDS)

    def test_schema_key_properties_unchanged(self):
        catalog = Catalog.from_dict(self.discovered_catalog_dict())
        with mock.patch.multiple(Context, catalog=catalog, stream_map={}, state={}), \
             mock.patch("singer.write_state"), \
             mock.patch("singer.write_schema") as write_schema:
            tap_jira.sync()

        emitted_keys = {call.args[0]: call.args[2] for call in write_schema.call_args_list}
        self.assertEqual(emitted_keys, {s.tap_stream_id: s.pk_fields for s in streams.ALL_STREAMS})


class TestMainSyncWithFilteredCatalog(SyncSchemaMessagesBase):
    """The connection flow: sync started with a saved, access-filtered catalog."""

    def test_main_emits_no_schema_for_excluded_stream(self):
        catalog = self.discovered_catalog_dict(forbidden_for("/rest/api/2/role"))
        args = Mock(config={}, state={}, properties=catalog, discover=False)
        client = Mock(is_on_prem_instance=False, login_timer=None)

        with mock.patch.multiple(Context, config=None, state=None, catalog=None,
                                 client=None, stream_map={}), \
             mock.patch("tap_jira.get_args", return_value=args), \
             mock.patch("tap_jira.Client", return_value=client), \
             mock.patch("tap_jira.discover") as discover, \
             mock.patch("singer.write_state"), \
             mock.patch("singer.write_schema") as write_schema:
            tap_jira.main()

        discover.assert_not_called()
        emitted = [call.args[0] for call in write_schema.call_args_list]
        self.assertNotIn("roles", emitted)
        self.assertEqual(emitted, [i for i in ALL_IDS if i != "roles"])
